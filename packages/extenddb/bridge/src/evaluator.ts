import wasm from "./evaluator.wasm";

/** The result of a program: a tag of one character, and a text that depends on the tag. */
export type Evaluation =
	| { tag: "holds" }
	| { tag: "condition_failed" }
	/** `text` is the envelope of the updated item. */
	| { tag: "write"; text: string }
	| { tag: "nothing" }
	/** `text` is the message for the client of ExtendDB. */
	| { tag: "invalid"; text: string };

type Exports = {
	memory: WebAssembly.Memory;
	allocate(length: number): number;
	release(pointer: number, length: number): void;
	evaluate(stored: number, storedLength: number, program: number, programLength: number): bigint;
};

let instance: Exports | undefined;

function evaluator(): Exports {
	if (instance === undefined) {
		// Some dependencies of the evaluator import functions of the JavaScript host, for example the clock.
		// No code path of the evaluator calls them.
		const imports: Record<string, Record<string, () => never>> = {};
		for (const { module, name } of WebAssembly.Module.imports(wasm)) {
			(imports[module] ??= {})[name] = () => {
				throw new Error(`the evaluator called ${module}.${name}`);
			};
		}
		instance = new WebAssembly.Instance(wasm, imports).exports as unknown as Exports;
	}
	return instance;
}

/** Runs the envelope of a program on the envelope of the stored item. `null` means that no item exists. */
export function evaluate(stored: string | null, program: string): Evaluation {
	try {
		return run(evaluator(), stored, program);
	} catch (error) {
		// A trap can leave the memory of the instance in a bad state, so the next call gets a new one.
		instance = undefined;
		throw error;
	}
}

function run(exports: Exports, stored: string | null, program: string): Evaluation {
	// `allocate` can move the memory, so each view is new.
	const pass = (text: string): [pointer: number, length: number] => {
		const bytes = new TextEncoder().encode(text);
		const pointer = exports.allocate(bytes.length);
		new Uint8Array(exports.memory.buffer, pointer, bytes.length).set(bytes);
		return [pointer, bytes.length];
	};
	const storedArgument = stored === null ? null : pass(stored);
	const programArgument = pass(program);
	const packed = BigInt.asUintN(64, exports.evaluate(...(storedArgument ?? [0, 0]), ...programArgument));
	const pointer = Number(packed >> 32n);
	const length = Number(packed & 0xffff_ffffn);
	const output = new TextDecoder().decode(new Uint8Array(exports.memory.buffer, pointer, length));
	exports.release(pointer, length);
	exports.release(...programArgument);
	if (storedArgument !== null) {
		exports.release(...storedArgument);
	}

	const text = output.slice(1);
	switch (output[0]) {
		case "H":
			return { tag: "holds" };
		case "C":
			return { tag: "condition_failed" };
		case "W":
			return { tag: "write", text };
		case "N":
			return { tag: "nothing" };
		case "V":
			return { tag: "invalid", text };
		default:
			throw new Error(`the evaluator failed: ${text}`);
	}
}
