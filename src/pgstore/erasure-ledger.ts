import { fromHex, toHex } from "../core/bytes.js";
import {
  type ErasureLedger,
  GENESIS_HASH,
  type ShredRecord,
  shredRecordHash,
} from "../core/index.js";
import { type DB, withTx } from "./db.js";

/** Postgres-backed hash-chained erasure ledger (table `pii_shreds`). */
export class PgErasureLedger implements ErasureLedger {
  constructor(private readonly db: DB) {}

  async migrate(): Promise<void> {
    await this.db.query(`
      CREATE TABLE IF NOT EXISTS pii_shreds (
        id               BIGSERIAL PRIMARY KEY,
        pii_id           UUID NOT NULL,
        erased_at        TIMESTAMPTZ NOT NULL,
        origin_global_id BIGINT NOT NULL DEFAULT 0,
        prev_hash        BYTEA NOT NULL,
        hash             BYTEA NOT NULL
      )`);
  }

  async append(piiId: string, erasedAt: Date, originGlobalId: number): Promise<void> {
    await withTx(this.db, async (tx) => {
      // Serialize appends so the chain stays linear across processes.
      await tx.query(`SELECT pg_advisory_xact_lock(hashtext('pii_shreds'))`);
      const tail = await tx.query(`SELECT hash FROM pii_shreds ORDER BY id DESC LIMIT 1`);
      const prevHash = tail.rows[0] ? toHex(tail.rows[0].hash as Buffer) : GENESIS_HASH;
      const hash = await shredRecordHash(prevHash, piiId, erasedAt, originGlobalId);
      await tx.query(
        `INSERT INTO pii_shreds (pii_id, erased_at, origin_global_id, prev_hash, hash)
         VALUES ($1, $2, $3, $4, $5)`,
        [
          piiId,
          erasedAt,
          originGlobalId,
          Buffer.from(fromHex(prevHash)),
          Buffer.from(fromHex(hash)),
        ],
      );
    });
  }

  async entries(): Promise<ShredRecord[]> {
    const { rows } = await this.db.query(
      `SELECT pii_id, erased_at, origin_global_id, prev_hash, hash FROM pii_shreds ORDER BY id ASC`,
    );
    return rows.map((r) => ({
      piiId: r.pii_id,
      erasedAt: r.erased_at,
      originGlobalId: Number(r.origin_global_id),
      prevHash: toHex(r.prev_hash),
      hash: toHex(r.hash),
    }));
  }
}
