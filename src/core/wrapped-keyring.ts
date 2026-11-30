import { aesGcmOpen, aesGcmSeal, concat, sha256, toHex } from "./bytes.js";
import { NoKeyListerError } from "./errors.js";
import type { KeyRing, KeyRingLister } from "./pii.js";

/** Envelope encryption: wraps per-subject data keys under a master key (KEK) — local AES, a KMS, Vault... */
export interface KeyWrapper {
  wrap(key: Uint8Array): Promise<Uint8Array>;
  unwrap(wrapped: Uint8Array): Promise<Uint8Array>;
  /** Identifies the KEK; stored with each wrapped key so rotation is detectable. */
  label(): string;
}

const enc = new TextEncoder();
const dec = new TextDecoder();

// blob = uint16-BE label length || label || wrapped
function encodeBlob(label: string, blob: Uint8Array): Uint8Array {
  const l = enc.encode(label);
  const head = new Uint8Array(2);
  new DataView(head.buffer).setUint16(0, l.length);
  return concat(head, l, blob);
}

function decodeBlob(b: Uint8Array): { label: string; blob: Uint8Array } {
  if (b.length < 2) throw new Error("es: wrapped keyring: blob too short");
  const n = new DataView(b.buffer, b.byteOffset, b.byteLength).getUint16(0);
  if (n > b.length - 2) throw new Error("es: wrapped keyring: corrupt label length");
  return { label: dec.decode(b.slice(2, 2 + n)), blob: b.slice(2 + n) };
}

/** A KeyRing that stores keys wrapped by a KeyWrapper in an underlying (untrusted) KeyRing. */
export class WrappedKeyRing implements KeyRing {
  constructor(
    readonly keys: KeyRing,
    public wrapper: KeyWrapper,
  ) {}

  async get(piiId: string): Promise<Uint8Array | null> {
    const stored = await this.keys.get(piiId);
    if (stored == null) return null;

    const { label, blob } = decodeBlob(stored);
    if (label !== this.wrapper.label()) {
      throw new Error(
        `es: wrapped keyring: stored key for ${piiId} was wrapped with "${label}" but the current wrapper is "${this.wrapper.label()}" (rotate first)`,
      );
    }
    return this.wrapper.unwrap(blob);
  }

  async put(piiId: string, key: Uint8Array): Promise<void> {
    await this.keys.put(piiId, encodeBlob(this.wrapper.label(), await this.wrapper.wrap(key)));
  }

  forget(piiId: string): Promise<void> {
    return this.keys.forget(piiId);
  }

  /**
   * Re-wrap every stored key under `newWrapper`, then switch to it. Needs an
   * underlying KeyRing that can list subjects. Not atomic, but resumable:
   * keys already under the new label are skipped, so if it fails midway
   * (the keyring still uses the old wrapper) just call it again.
   */
  async rotate(newWrapper: KeyWrapper): Promise<void> {
    const lister = this.keys as Partial<KeyRingLister>;
    if (typeof lister.subjects !== "function") throw new NoKeyListerError();

    for (const piiId of await lister.subjects()) {
      const stored = await this.keys.get(piiId);
      if (stored == null) continue; // forgotten in the meantime
      const { label, blob } = decodeBlob(stored);
      if (label === newWrapper.label()) continue; // already rotated (resumable)
      if (label !== this.wrapper.label()) {
        throw new Error(
          `es: wrapped keyring: rotation: stored key for ${piiId} was wrapped with "${label}" but the current wrapper is "${this.wrapper.label()}"`,
        );
      }
      const key = await this.wrapper.unwrap(blob);
      await this.keys.put(piiId, encodeBlob(newWrapper.label(), await newWrapper.wrap(key)));
    }
    this.wrapper = newWrapper;
  }
}

/** KeyWrapper with a local AES-GCM master key (16, 24 or 32 bytes). The label is bound as AAD. */
export class AesGcmWrapper implements KeyWrapper {
  readonly #masterKey: Uint8Array;
  readonly #label: string;

  private constructor(masterKey: Uint8Array, label: string) {
    this.#masterKey = masterKey;
    this.#label = label;
  }

  /** Empty label → derived from the master key ("aes:" + first 4 bytes of its SHA-256). */
  static async create(masterKey: Uint8Array, label = ""): Promise<AesGcmWrapper> {
    if (![16, 24, 32].includes(masterKey.length)) {
      throw new Error(
        `es: aes wrapper: master key must be 16, 24 or 32 bytes, got ${masterKey.length}`,
      );
    }
    if (label === "") label = `aes:${toHex((await sha256(masterKey)).slice(0, 4))}`;
    return new AesGcmWrapper(masterKey.slice(), label);
  }

  wrap(key: Uint8Array) {
    return aesGcmSeal(this.#masterKey, key, enc.encode(this.#label));
  }

  async unwrap(wrapped: Uint8Array) {
    try {
      return await aesGcmOpen(this.#masterKey, wrapped, enc.encode(this.#label));
    } catch (err) {
      throw new Error("es: aes wrapper: open", { cause: err });
    }
  }

  label() {
    return this.#label;
  }
}
