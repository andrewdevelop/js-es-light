import type { KeyRing, KeyRingLister } from "../core/index.js";
import type { DB } from "./db.js";

/** Postgres-backed KeyRing (table `pii_keys`). Wrap it in a WrappedKeyRing so keys are never stored in the clear. */
export class PgKeyRing implements KeyRing, KeyRingLister {
  constructor(private readonly db: DB) {}

  async migrate(): Promise<void> {
    await this.db.query(`
      CREATE TABLE IF NOT EXISTS pii_keys (
        pii_id UUID PRIMARY KEY,
        key    BYTEA NOT NULL
      )`);
  }

  async get(piiId: string) {
    const { rows } = await this.db.query(`SELECT key FROM pii_keys WHERE pii_id = $1`, [piiId]);
    return rows[0] ? new Uint8Array(rows[0].key as Buffer) : null;
  }

  async put(piiId: string, key: Uint8Array) {
    await this.db.query(
      `INSERT INTO pii_keys (pii_id, key) VALUES ($1, $2)
       ON CONFLICT (pii_id) DO UPDATE SET key = EXCLUDED.key`,
      [piiId, Buffer.from(key)],
    );
  }

  async forget(piiId: string) {
    await this.db.query(`DELETE FROM pii_keys WHERE pii_id = $1`, [piiId]);
  }

  async subjects() {
    const { rows } = await this.db.query(`SELECT pii_id FROM pii_keys`);
    return rows.map((r) => r.pii_id as string);
  }
}
