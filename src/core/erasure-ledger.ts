import { concat, fromHex, sha256, toHex, uuidToBytes } from "./bytes.js";
import { isError, NoErasureRecordError, SubjectNotFoundError } from "./errors.js";
import type { KeyRing } from "./pii.js";
import type { PiiLookup } from "./pii-lookup.js";

/** 32 zero bytes, hex — the PrevHash of the first record. */
export const GENESIS_HASH = "0".repeat(64);

/** One link in the hash chain: tamper-evident proof that an erasure happened. Hashes are hex. */
export interface ShredRecord {
  piiId: string;
  erasedAt: Date;
  originGlobalId: number;
  prevHash: string;
  hash: string;
}

/**
 * SHA-256(prev[32] || piiId[16] || unixSeconds[8, BE] || originGlobalId[8, BE]).
 * Byte-compatible with go-es-light's ledger, so a chain can move between the two.
 */
export async function shredRecordHash(
  prevHash: string,
  piiId: string,
  erasedAt: Date,
  originGlobalId: number,
): Promise<string> {
  const nums = new DataView(new ArrayBuffer(16));
  nums.setBigUint64(0, BigInt(Math.floor(erasedAt.getTime() / 1000)));
  nums.setBigUint64(8, BigInt(originGlobalId));
  return toHex(
    await sha256(concat(fromHex(prevHash), uuidToBytes(piiId), new Uint8Array(nums.buffer))),
  );
}

/** Recomputes the whole chain; throws at the first broken link. */
export async function checkShredChain(records: ShredRecord[]): Promise<void> {
  let prev = GENESIS_HASH;
  for (const [i, r] of records.entries()) {
    if (r.prevHash !== prev) {
      throw new Error(`es: pii: shred chain breaks at record ${i}: PrevHash mismatch`);
    }
    if (r.hash !== (await shredRecordHash(prev, r.piiId, r.erasedAt, r.originGlobalId))) {
      throw new Error(`es: pii: shred chain breaks at record ${i}: Hash mismatch`);
    }
    prev = r.hash;
  }
}

/** Append-only: implementations must serialize appends so the chain stays linear. */
export interface ErasureLedger {
  append(piiId: string, erasedAt: Date, originGlobalId: number): Promise<void>;
  entries(): Promise<ShredRecord[]>;
}

export interface ErasureProof {
  subject: string;
  erasures: ShredRecord[];
  keyForgotten: boolean;
  eventsUnrecoverable: boolean;
}

/** Independently proves a subject was erased: chain intact, key gone, PII-bearing events undecryptable. */
export class ErasureVerifier {
  constructor(
    readonly events: PiiLookup,
    readonly keys: KeyRing,
    readonly ledger: ErasureLedger,
  ) {}

  /**
   * Resolves with the proof on success. Throws NoErasureRecordError (no
   * ledger entry) or a plain Error describing what still decrypts.
   */
  async verify(piiId: string): Promise<ErasureProof> {
    const all = await this.ledger.entries();
    await checkShredChain(all);

    const proof: ErasureProof = {
      subject: piiId,
      erasures: all.filter((r) => r.piiId === piiId),
      keyForgotten: false,
      eventsUnrecoverable: false,
    };
    if (proof.erasures.length === 0) throw new NoErasureRecordError();

    proof.keyForgotten = (await this.keys.get(piiId)) == null;

    try {
      const events = await this.events.fetchByPiiId(piiId);
      // Unrecoverable unless some PII-bearing event still decrypts.
      proof.eventsUnrecoverable = !events.some((e) => e.piiFields != null && !e.piiUnrecoverable);
    } catch (err) {
      if (!isError(err, SubjectNotFoundError)) throw err;
      proof.eventsUnrecoverable = true;
    }

    if (!proof.keyForgotten) {
      throw Object.assign(
        new Error(`es: pii: verification of ${piiId}: key still exists in the keyring`),
        { proof },
      );
    }
    if (!proof.eventsUnrecoverable) {
      throw Object.assign(
        new Error(`es: pii: verification of ${piiId}: some PII-bearing events still decrypt`),
        { proof },
      );
    }
    return proof;
  }
}
