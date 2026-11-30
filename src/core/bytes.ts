// Small helpers over WebCrypto so the core runs on Node, Bun, Deno and Workers alike.

export const toBase64 = (b: Uint8Array): string => {
  let s = "";
  for (const x of b) s += String.fromCharCode(x);
  return btoa(s);
};

export const fromBase64 = (s: string): Uint8Array =>
  Uint8Array.from(atob(s), (c) => c.charCodeAt(0));

export const toHex = (b: Uint8Array): string =>
  Array.from(b, (x) => x.toString(16).padStart(2, "0")).join("");

export const fromHex = (h: string): Uint8Array => {
  const out = new Uint8Array(h.length / 2);
  for (let i = 0; i < out.length; i++) out[i] = parseInt(h.slice(i * 2, i * 2 + 2), 16);
  return out;
};

export const uuidToBytes = (uuid: string): Uint8Array => fromHex(uuid.replaceAll("-", ""));

export const concat = (...parts: Uint8Array[]): Uint8Array => {
  const out = new Uint8Array(parts.reduce((n, p) => n + p.length, 0));
  let o = 0;
  for (const p of parts) {
    out.set(p, o);
    o += p.length;
  }
  return out;
};

export const randomBytes = (n: number): Uint8Array => crypto.getRandomValues(new Uint8Array(n));

const NONCE = 12;

/** AES-GCM; output = nonce || ciphertext || tag (same layout as Go's gcm.Seal(nonce, nonce, ...)). */
export async function aesGcmSeal(key: Uint8Array, plaintext: Uint8Array, aad?: Uint8Array) {
  const k = await crypto.subtle.importKey("raw", key as BufferSource, "AES-GCM", false, [
    "encrypt",
  ]);
  const nonce = randomBytes(NONCE);
  const ct = new Uint8Array(
    await crypto.subtle.encrypt(
      {
        name: "AES-GCM",
        iv: nonce as BufferSource,
        additionalData: aad as BufferSource | undefined,
      },
      k,
      plaintext as BufferSource,
    ),
  );
  return concat(nonce, ct);
}

export async function aesGcmOpen(key: Uint8Array, blob: Uint8Array, aad?: Uint8Array) {
  if (blob.length < NONCE) throw new Error("es: ciphertext too short");
  const k = await crypto.subtle.importKey("raw", key as BufferSource, "AES-GCM", false, [
    "decrypt",
  ]);
  return new Uint8Array(
    await crypto.subtle.decrypt(
      {
        name: "AES-GCM",
        iv: blob.slice(0, NONCE) as BufferSource,
        additionalData: aad as BufferSource | undefined,
      },
      k,
      blob.slice(NONCE) as BufferSource,
    ),
  );
}

export async function sha256(data: Uint8Array): Promise<Uint8Array> {
  return new Uint8Array(await crypto.subtle.digest("SHA-256", data as BufferSource));
}
