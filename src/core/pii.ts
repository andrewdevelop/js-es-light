import { aesGcmOpen, aesGcmSeal, fromBase64, randomBytes, toBase64 } from "./bytes.js";
import type { EventSpec } from "./define-event.js";
import type { DomainEvent } from "./event.js";

/**
 * Per-subject key storage. `get` returns null for an unknown or forgotten
 * subject. Forgetting a key IS the erasure: every PII field encrypted with
 * it becomes unrecoverable ciphertext (crypto-shredding), while the
 * append-only event log itself is never rewritten.
 */
export interface KeyRing {
  get(piiId: string): Promise<Uint8Array | null>;
  put(piiId: string, key: Uint8Array): Promise<void>;
  forget(piiId: string): Promise<void>;
}

/** Optional KeyRing capability, needed by WrappedKeyRing.rotate. */
export interface KeyRingLister {
  subjects(): Promise<string[]>;
}

const enc = new TextEncoder();
const dec = new TextDecoder();

/** Encrypts/decrypts the payload fields an event declares as PII. */
export class PiiAnonymizer {
  constructor(readonly keys: KeyRing) {}

  /**
   * Encrypt the spec's PII fields of `event.payload` in place (AES-256-GCM,
   * key generated on first use for event.piiId) and record the manifest in
   * `event.piiFields`. No-op without a piiId or declared fields.
   */
  async seal(event: DomainEvent, spec: EventSpec<any> | undefined): Promise<void> {
    const fields = spec?.pii ?? [];
    if (event.piiId == null || fields.length === 0) return;

    let key = await this.keys.get(event.piiId);
    if (key == null) {
      key = randomBytes(32);
      await this.keys.put(event.piiId, key);
    }

    const payload = { ...(event.payload as Record<string, unknown>) };
    for (const field of fields) {
      if (!(field in payload)) continue;
      const ct = await aesGcmSeal(key, enc.encode(JSON.stringify(payload[field])));
      payload[field] = toBase64(ct);
    }
    event.payload = payload;
    event.piiFields = { payload: [...fields] };
  }

  /**
   * Returns a decrypted copy of `event`. If the subject's key is gone the
   * copy keeps the ciphertext and gets `piiUnrecoverable = true`.
   */
  async open(event: DomainEvent): Promise<DomainEvent> {
    const out: DomainEvent = { ...event };
    const fields = event.piiFields?.payload;
    if (event.piiId == null || !fields?.length) return out;

    const key = await this.keys.get(event.piiId);
    if (key == null) {
      out.piiUnrecoverable = true;
      return out;
    }

    const payload = { ...(event.payload as Record<string, unknown>) };
    for (const field of fields) {
      const v = payload[field];
      if (typeof v !== "string") continue; // not our encrypted-field shape
      try {
        payload[field] = JSON.parse(dec.decode(await aesGcmOpen(key, fromBase64(v))));
      } catch (err) {
        throw new Error(`es: pii: decrypt field "${field}"`, { cause: err });
      }
    }
    out.payload = payload;
    return out;
  }

  forget(piiId: string): Promise<void> {
    return this.keys.forget(piiId);
  }
}
