import type { AdvisoryLock } from "../core/index.js";
import type { DB, PoolClientLike } from "./db.js";

/**
 * Session-level Postgres advisory lock — e.g. projector leader election.
 * Holds a dedicated connection while acquired; if the process dies, Postgres
 * drops the lock with the connection.
 */
export class PgAdvisoryLock implements AdvisoryLock {
  #client: PoolClientLike | null = null;

  constructor(
    private readonly db: DB,
    readonly name: string,
  ) {}

  async tryAcquire(signal?: AbortSignal): Promise<boolean> {
    signal?.throwIfAborted();
    const client = await this.db.connect();
    try {
      const { rows } = await client.query(`SELECT pg_try_advisory_lock(hashtext($1)) AS acquired`, [
        this.name,
      ]);
      if (!rows[0]?.acquired) {
        client.release();
        return false;
      }
    } catch (err) {
      client.release(true);
      throw new Error("pgstore: try advisory lock", { cause: err });
    }
    this.#client = client;
    return true;
  }

  async release(): Promise<void> {
    const client = this.#client;
    if (!client) return;
    this.#client = null;
    try {
      await client.query(`SELECT pg_advisory_unlock(hashtext($1))`, [this.name]);
      client.release();
    } catch (err) {
      client.release(true); // drop the connection: that releases the lock too
      throw new Error("pgstore: advisory unlock", { cause: err });
    }
  }
}
