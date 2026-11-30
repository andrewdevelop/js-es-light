import {
  AggregateNotFoundError,
  type Checkpointer,
  ConcurrencyConflictError,
  type DomainEvent,
  type EventStore,
  GLOBAL_TENANT_ID,
  type PiiLookup,
  type StoreOptions,
  SubjectNotFoundError,
} from "../core/index.js";
import { type DB, type Queryable, withTx } from "./db.js";

/** Fallback poll interval for StreamAll when no NOTIFY arrives. */
export const DEFAULT_POLL_INTERVAL_MS = 2000;

export interface PgStoreOptions {
  /** Persist actorId/actorType (adds columns on migrate). */
  actorTracking?: boolean;
  /** Persist piiId/piiFields and enable fetchByPiiId. */
  piiTracking?: boolean;
  /**
   * Connection string for the dedicated LISTEN connection `streamAll` uses.
   * Without it, `streamAll` just polls.
   */
  connectionString?: string;
  pollIntervalMs?: number;
}

export interface MigrateOptions {
  /** Row-level security: a tenant-scoped session sees its tenant + global events; no scope = everything. */
  tenantIsolation?: boolean;
  /** RLS strict: no tenant scope = no rows (even with `allTenants`). Cross-tenant readers need a role with `grantTenantBypass`. Implies tenantIsolation. */
  strictTenantIsolation?: boolean;
}

const NOTIFY_CHANNEL = "events_channel";

export class PgStore implements EventStore, Checkpointer, PiiLookup {
  readonly #actor: boolean;
  readonly #pii: boolean;
  readonly #connectionString?: string;
  readonly #pollMs: number;

  constructor(
    private readonly db: DB,
    options: PgStoreOptions = {},
  ) {
    this.#actor = options.actorTracking ?? false;
    this.#pii = options.piiTracking ?? false;
    this.#connectionString = options.connectionString;
    this.#pollMs = options.pollIntervalMs ?? DEFAULT_POLL_INTERVAL_MS;
  }

  /** Idempotent; works against a brand-new empty database. */
  async migrate(options: MigrateOptions = {}): Promise<void> {
    const strict = options.strictTenantIsolation ?? false;
    const isolate = (options.tenantIsolation ?? false) || strict;

    const stmts = [
      `CREATE TABLE IF NOT EXISTS events (
        global_id         BIGSERIAL PRIMARY KEY,
        id                UUID NOT NULL,
        aggregate_id      UUID NOT NULL,
        aggregate_version BIGINT NOT NULL,
        version           INT NOT NULL DEFAULT 1,
        name              TEXT NOT NULL,
        payload           JSONB NOT NULL,
        occurred_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
        UNIQUE (aggregate_id, aggregate_version)
      )`,
      `CREATE TABLE IF NOT EXISTS checkpoints (
        name           TEXT PRIMARY KEY,
        last_global_id BIGINT NOT NULL DEFAULT 0
      )`,
      `CREATE OR REPLACE FUNCTION notify_events() RETURNS trigger AS $$
       BEGIN
         PERFORM pg_notify('${NOTIFY_CHANNEL}', NEW.global_id::text);
         RETURN NEW;
       END;
       $$ LANGUAGE plpgsql`,
      `DROP TRIGGER IF EXISTS events_notify ON events`,
      `CREATE TRIGGER events_notify AFTER INSERT ON events
         FOR EACH ROW EXECUTE FUNCTION notify_events()`,
      `ALTER TABLE events ADD COLUMN IF NOT EXISTS tenant_id UUID NOT NULL DEFAULT '${GLOBAL_TENANT_ID}'`,
      `ALTER TABLE events ADD COLUMN IF NOT EXISTS metadata JSONB`,
      // The original UNIQUE(aggregate_id, aggregate_version) stays; the tenant-aware one adds scope.
      `DO $$
       BEGIN
         IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'events_tenant_version_unique') THEN
           ALTER TABLE events ADD CONSTRAINT events_tenant_version_unique
             UNIQUE (tenant_id, aggregate_id, aggregate_version);
         END IF;
       END $$`,
      `CREATE INDEX IF NOT EXISTS events_tenant_global_idx ON events (tenant_id, global_id)`,
    ];

    if (this.#actor) {
      stmts.push(
        `ALTER TABLE events ADD COLUMN IF NOT EXISTS actor_id UUID`,
        `ALTER TABLE events ADD COLUMN IF NOT EXISTS actor_type TEXT`,
      );
    }
    if (this.#pii) {
      stmts.push(
        `ALTER TABLE events ADD COLUMN IF NOT EXISTS pii_id UUID`,
        `ALTER TABLE events ADD COLUMN IF NOT EXISTS pii_fields JSONB`,
        `CREATE INDEX IF NOT EXISTS events_pii_id_idx ON events (pii_id)`,
      );
    }
    if (isolate) {
      const noScope = strict ? "false" : "true";
      stmts.push(
        `ALTER TABLE events ENABLE ROW LEVEL SECURITY`,
        `ALTER TABLE events FORCE ROW LEVEL SECURITY`,
        `DROP POLICY IF EXISTS events_tenant_isolation ON events`,
        `CREATE POLICY events_tenant_isolation ON events USING (
           CASE WHEN coalesce(current_setting('app.tenant_id', true), '') = ''
             THEN ${noScope}
             ELSE tenant_id = current_setting('app.tenant_id', true)::uuid
               OR tenant_id = '${GLOBAL_TENANT_ID}'
           END)`,
      );
    }

    for (const stmt of stmts) {
      try {
        await this.db.query(stmt);
      } catch (err) {
        throw new Error("pgstore: migrate", { cause: err });
      }
    }
  }

  /** `ALTER ROLE … BYPASSRLS` — for admin/projector roles that must span tenants. */
  async grantTenantBypass(role: string): Promise<void> {
    await this.db.query(`ALTER ROLE ${quoteIdent(role)} BYPASSRLS`);
  }
  async revokeTenantBypass(role: string): Promise<void> {
    await this.db.query(`ALTER ROLE ${quoteIdent(role)} NOBYPASSRLS`);
  }

  async commit(events: DomainEvent[], expectedVersion: number, opts?: StoreOptions): Promise<void> {
    if (events.length === 0) return;
    const aggregateId = events[0]!.aggregateId;

    if (opts?.tenantId !== undefined) {
      for (const e of events) if (e.tenantId === GLOBAL_TENANT_ID) e.tenantId = opts.tenantId;
    }
    if (!this.#actor && events.some((e) => e.actorId != null || e.actorType != null)) {
      throw new Error(
        `pgstore: an event carries an actor but this store wasn't built with actorTracking`,
      );
    }
    if (!this.#pii && events.some((e) => e.piiId != null || e.piiFields != null)) {
      throw new Error(
        `pgstore: an event carries a piiId but this store wasn't built with piiTracking`,
      );
    }

    const columns = [
      "id",
      "tenant_id",
      "aggregate_id",
      "aggregate_version",
      "version",
      "name",
      "payload",
      "metadata",
    ];
    if (this.#actor) columns.push("actor_id", "actor_type");
    if (this.#pii) columns.push("pii_id", "pii_fields");
    columns.push("occurred_at");
    const insert =
      `INSERT INTO events (${columns.join(", ")}) VALUES (${columns.map((_, i) => `$${i + 1}`).join(", ")})` +
      ` RETURNING global_id`;

    try {
      await withTx(this.db, async (tx) => {
        await setTenantContext(tx, opts);
        // One writer per aggregate at a time: the version check below can't race.
        await tx.query(`SELECT pg_advisory_xact_lock(hashtext($1))`, [aggregateId]);

        const args: unknown[] = [aggregateId];
        let where = "aggregate_id = $1";
        if (opts?.tenantId !== undefined) {
          args.push(opts.tenantId);
          where += " AND tenant_id = $2";
        }
        const { rows } = await tx.query(
          `SELECT COALESCE(MAX(aggregate_version), 0) AS v FROM events WHERE ${where}`,
          args,
        );
        if (Number(rows[0].v) !== expectedVersion) throw new ConcurrencyConflictError();

        for (const e of events) {
          opts?.signal?.throwIfAborted();
          const values: unknown[] = [
            e.id,
            e.tenantId,
            e.aggregateId,
            e.aggregateVersion,
            e.version,
            e.name,
            JSON.stringify(e.payload),
            json(e.metadata),
          ];
          if (this.#actor) values.push(e.actorId, e.actorType);
          if (this.#pii) values.push(e.piiId, json(e.piiFields));
          values.push(e.occurredAt);

          const res = await tx.query(insert, values);
          e.globalId = Number(res.rows[0].global_id);
        }
      });
    } catch (err) {
      if ((err as { code?: string })?.code === "23505") {
        // unique (tenant, aggregate, version) — a concurrent writer won
        throw new ConcurrencyConflictError(undefined, { cause: err });
      }
      throw err;
    }
  }

  async load(id: string, opts?: StoreOptions): Promise<DomainEvent[]> {
    const { where, args } = scope(["aggregate_id = $1"], [id], opts);
    const events = await this.#query(
      `SELECT ${this.#columns()} FROM events WHERE ${where} ORDER BY aggregate_version ASC`,
      args,
      opts,
    );
    if (events.length === 0) throw new AggregateNotFoundError();
    return events;
  }

  fetchAfter(lastId: number, limit: number, opts?: StoreOptions): Promise<DomainEvent[]> {
    const { where, args } = scope(["global_id > $1"], [lastId], opts);
    const lim = limit > 0 ? ` LIMIT ${Math.floor(limit)}` : "";
    return this.#query(
      `SELECT ${this.#columns()} FROM events WHERE ${where} ORDER BY global_id ASC${lim}`,
      args,
      opts,
    );
  }

  async fetchByPiiId(piiId: string, opts?: StoreOptions): Promise<DomainEvent[]> {
    if (!this.#pii)
      throw new Error("pgstore: fetchByPiiId needs the store to be built with piiTracking");
    const { where, args } = scope(["pii_id = $1"], [piiId], opts);
    const events = await this.#query(
      `SELECT ${this.#columns()} FROM events WHERE ${where} ORDER BY global_id ASC`,
      args,
      opts,
    );
    if (events.length === 0) throw new SubjectNotFoundError();
    return events;
  }

  /**
   * Backfill from the beginning, then follow live: woken by LISTEN/NOTIFY
   * when `connectionString` is configured, with a polling fallback either way.
   */
  async *streamAll(opts?: StoreOptions): AsyncGenerator<DomainEvent> {
    const signal = opts?.signal;
    if (signal?.aborted) return;

    let wake: (() => void) | null = null;
    let nudged = false; // a NOTIFY that lands mid-fetch must not be lost
    const nudge = () => {
      nudged = true;
      wake?.();
    };
    const listener = await this.#listen(nudge);
    signal?.addEventListener("abort", nudge, { once: true });

    try {
      let lastId = 0;
      while (!signal?.aborted) {
        nudged = false;
        const batch = await this.fetchAfter(lastId, 500, opts);
        for (const e of batch) {
          yield e;
          lastId = e.globalId;
          if (signal?.aborted) return;
        }
        if (batch.length > 0 || nudged) continue; // drain before sleeping

        await new Promise<void>((resolve) => {
          const timer = setTimeout(done, this.#pollMs);
          function done() {
            clearTimeout(timer);
            wake = null;
            resolve();
          }
          wake = done;
        });
      }
    } finally {
      signal?.removeEventListener("abort", nudge);
      await listener?.close();
    }
  }

  async #listen(onNotify: () => void): Promise<{ close(): Promise<void> } | null> {
    if (!this.#connectionString) return null;
    const pg = (await import("pg")).default;
    const client = new pg.Client({ connectionString: this.#connectionString });
    // A dead LISTEN connection degrades to polling instead of killing the stream.
    client.on("error", () => {});
    client.on("notification", onNotify);
    try {
      await client.connect();
      await client.query(`LISTEN ${NOTIFY_CHANNEL}`);
    } catch (err) {
      await client.end().catch(() => {});
      throw new Error("pgstore: listen", { cause: err });
    }
    return { close: () => client.end().catch(() => {}) };
  }

  async get(name: string): Promise<number> {
    const { rows } = await this.db.query(`SELECT last_global_id FROM checkpoints WHERE name = $1`, [
      name,
    ]);
    return rows[0] ? Number(rows[0].last_global_id) : 0;
  }

  async save(name: string, lastId: number): Promise<void> {
    await this.db.query(
      `INSERT INTO checkpoints (name, last_global_id) VALUES ($1, $2)
       ON CONFLICT (name) DO UPDATE SET last_global_id = EXCLUDED.last_global_id`,
      [name, lastId],
    );
  }

  #columns(): string {
    const cols = [
      "global_id",
      "id",
      "tenant_id",
      "aggregate_id",
      "aggregate_version",
      "version",
      "name",
      "payload",
      "metadata",
    ];
    if (this.#actor) cols.push("actor_id", "actor_type");
    if (this.#pii) cols.push("pii_id", "pii_fields");
    cols.push("occurred_at");
    return cols.join(", ");
  }

  async #query(sql: string, args: unknown[], opts?: StoreOptions): Promise<DomainEvent[]> {
    opts?.signal?.throwIfAborted();
    // Scoped reads run in a tx so `set_config(..., true)` (RLS context) stays on one connection.
    const rows =
      opts?.tenantId === undefined && !opts?.allTenants
        ? (await this.db.query(sql, args)).rows
        : await withTx(
            this.db,
            async (tx) => {
              await setTenantContext(tx, opts);
              return (await tx.query(sql, args)).rows;
            },
            { readOnly: true },
          );
    return rows.map((r) => this.#toEvent(r));
  }

  #toEvent(r: any): DomainEvent {
    return {
      globalId: Number(r.global_id),
      id: r.id,
      tenantId: r.tenant_id,
      aggregateId: r.aggregate_id,
      aggregateVersion: Number(r.aggregate_version),
      version: r.version,
      name: r.name,
      payload: r.payload,
      metadata: r.metadata ?? null,
      actorId: this.#actor ? (r.actor_id ?? null) : null,
      actorType: this.#actor ? (r.actor_type ?? null) : null,
      piiId: this.#pii ? (r.pii_id ?? null) : null,
      piiFields: this.#pii ? (r.pii_fields ?? null) : null,
      piiUnrecoverable: false,
      occurredAt: r.occurred_at,
    };
  }
}

/** Appends `tenant_id IN (tenant, global)` when scoped. Placeholders continue after `args`. */
function scope(conds: string[], args: unknown[], opts?: StoreOptions) {
  const where = [...conds];
  const a = [...args];
  if (opts?.tenantId !== undefined) {
    where.push(`tenant_id IN ($${a.length + 1}, $${a.length + 2})`);
    a.push(opts.tenantId, GLOBAL_TENANT_ID);
  }
  return { where: where.join(" AND "), args: a };
}

async function setTenantContext(tx: Queryable, opts?: StoreOptions) {
  if (opts?.tenantId !== undefined) {
    await tx.query(`SELECT set_config('app.tenant_id', $1, true)`, [opts.tenantId]);
  } else if (opts?.allTenants) {
    await tx.query(`SELECT set_config('app.tenant_id', '', true)`);
  }
}

const json = (v: unknown) => (v == null ? null : JSON.stringify(v));

const quoteIdent = (s: string) => `"${s.replaceAll('"', '""')}"`;
