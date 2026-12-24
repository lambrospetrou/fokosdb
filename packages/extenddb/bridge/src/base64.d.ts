// The base64 methods of the runtime. The library of TypeScript 5 does not declare them.
interface Uint8ArrayConstructor {
	fromBase64(text: string): Uint8Array<ArrayBuffer>;
}
interface Uint8Array {
	toBase64(): string;
}
