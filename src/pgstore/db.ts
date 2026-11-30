/** The slice of `pg.Pool` / `pg.PoolClient` pgstore uses — pass a `pg.Pool` as is. */
export interface Queryable {
  query(text: string, values?: unknown[]): Promise<{ rows: any[]; rowCount?: number | null }>;
}

export interface PoolClientLike extends Queryable {
  release(err?: Error | boolean): void;
}

export interface DB extends Queryable {
  connect(): Promise<PoolClientLike>;
}

/** Run `fn` inside a transaction on a dedicated connection. */
export async function withTx<T>(
  db: DB,
  fn: (tx: Queryable) => Promise<T>,
  opts: { readOnly?: boolean } = {},
): Promise<T> {
  const client = await db.connect();
  let broken = false;
  try {
    await client.query(opts.readOnly ? "BEGIN READ ONLY" : "BEGIN");
    try {
      const result = await fn(client);
      await client.query("COMMIT");
      return result;
    } catch (err) {
      try {
        await client.query("ROLLBACK");
      } catch {
        broken = true; // connection is unusable — don't return it to the pool
      }
      throw err;
    }
  } finally {
    client.release(broken || undefined);
  }
}
