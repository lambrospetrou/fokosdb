/**
 * Ack IDs. An ack ID names the subscription shard that owns the message, and the pull server that handed it
 * out, so an ack goes straight to them. The service signs it with HMAC-SHA-256 and checks the signature, so
 * a caller cannot ack the messages of another subscription.
 */
import { env } from "cloudflare:workers";
import type { MessageAddress } from "./types.js";

/** `index` is the subscription shard. `server` is the pull server, or -1 for a push delivery. */
export type AckAddress = MessageAddress & { region: string; index: number; server: number };

let keyPromise: Promise<CryptoKey> | undefined;
function hmacKey(): Promise<CryptoKey> {
	keyPromise ??= crypto.subtle.importKey("raw", new TextEncoder().encode(env.ACK_ID_KEY), { name: "HMAC", hash: "SHA-256" }, false, [
		"sign",
	]);
	return keyPromise;
}

async function signature(scope: string, body: string): Promise<string> {
	const mac = await crypto.subtle.sign("HMAC", await hmacKey(), new TextEncoder().encode(`${scope}|${body}`));
	return btoa(String.fromCharCode(...new Uint8Array(mac).slice(0, 12)))
		.replaceAll("+", "-")
		.replaceAll("/", "_");
}

/** `scope` is `{topic}/{subscription}`. */
export async function encodeAckId(scope: string, a: AckAddress): Promise<string> {
	const body = `${a.region}.${a.index}.${a.epoch}.${a.block}.${a.idx}.${a.gen}.${a.server}`;
	return `${body}.${await signature(scope, body)}`;
}

/** Returns the address, or undefined when the ack ID is not valid for the scope. */
export async function decodeAckId(scope: string, ackId: string): Promise<AckAddress | undefined> {
	const cut = ackId.lastIndexOf(".");
	if (cut < 0) return undefined;
	const body = ackId.slice(0, cut);
	if ((await signature(scope, body)) !== ackId.slice(cut + 1)) return undefined;
	const [region, ...nums] = body.split(".");
	const [index, epoch, block, idx, gen, server] = nums.map(Number);
	const all = [index, epoch, block, idx, gen, server];
	if (region === undefined || nums.length !== 6 || all.some((n) => !Number.isInteger(n))) return undefined;
	return { region, index: index!, epoch: epoch!, block: block!, idx: idx!, gen: gen!, server: server! };
}
