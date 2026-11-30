// Integration tests against a real Postgres. Skipped unless ES_PG_DSN is set:
//   docker run -d -e POSTGRES_PASSWORD=pw -e POSTGRES_DB=es -p 55432:5432 postgres:16-alpine
//   ES_PG_DSN=postgres://postgres:pw@localhost:55432/es npm test
import pg from "pg";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  AesGcmWrapper,
  AggregateNotFoundError,
  ConcurrencyConflictError,
  checkShredChain,
  type DomainEvent,
  ErasureVerifier,
  PiiAnonymizer,
  PiiEventStore,
  Repository,
  retryOnConflict,
  SubjectExporter,
  SubjectNotFoundError,
  WrappedKeyRing,
} from "../src/core/index.js";
import { PgAdvisoryLock, PgErasureLedger, PgKeyRing, PgStore } from "../src/pgstore/index.js";
import { newUser, Registered, User } from "./fixtures.js";

const DSN = process.env.ES_PG_DSN;

describe.skipIf(!DSN)("pgstore (integration)", () => {
  let pool: pg.Pool;
  let store: PgStore;

  beforeAll(async () => {
    pool = new pg.Pool({ connectionString: DSN, max: 20 });
    await pool.query(`DROP SCHEMA public CASCADE; CREATE SCHEMA public`);
    store = new PgStore(pool, {
      actorTracking: true,
      piiTracking: true,
      connectionString: DSN,
      pollIntervalMs: 100,
    });
    await store.migrate();
    await store.migrate(); // idempotent
    await new PgKeyRing(pool).migrate();
    await new PgErasureLedger(pool).migrate();
  });
  afterAll(() => pool.end());

  const repo = () => new Repository(store, User);

  it("round-trips events incl. actor/metadata/occurredAt", async () => {
    const u = newUser();
    const when = new Date("2021-03-04T05:06:07.123Z");
    u.recordThat(
      Registered,
      { email: "a", name: "A" },
      {
        actor: { id: crypto.randomUUID(), type: "admin" },
        metadata: { ip: "1.2.3.4" },
        occurredAt: when,
        eventVersion: 3,
      },
    );
    await repo().save(u);
    const [e] = await store.load(u.id);
    expect(e).toMatchObject({
      name: "user.registered",
      aggregateVersion: 1,
      version: 3,
      metadata: { ip: "1.2.3.4" },
      actorType: "admin",
    });
    expect(e!.occurredAt).toEqual(when);
    expect(e!.globalId).toBeGreaterThan(0);
    expect(typeof e!.globalId).toBe("number");
    await expect(store.load(crypto.randomUUID())).rejects.toBeInstanceOf(AggregateNotFoundError);
  });

  it("rejects stale versions and keeps batches atomic", async () => {
    const u = newUser();
    u.register("a", "A");
    await repo().save(u);

    const stale = newUser(u.id);
    stale.register("b", "B");
    await expect(repo().save(stale)).rejects.toBeInstanceOf(ConcurrencyConflictError);

    const batch = await repo().load(u.id);
    batch.changeEmail("x");
    batch.changeEmail("y");
    batch.getUncommittedEvents()[1]!.name = undefined as unknown as string; // NOT NULL violation on the 2nd insert
    await expect(repo().save(batch)).rejects.toThrow();
    expect(await store.load(u.id)).toHaveLength(1); // first insert rolled back too
  });

  it("paginates fetchAfter and checkpoints", async () => {
    const base = (await store.fetchAfter(0, 0)).at(-1)!.globalId;
    for (let i = 0; i < 5; i++) {
      const u = newUser();
      u.register(`e${i}`, "x");
      await repo().save(u);
    }
    const p1 = await store.fetchAfter(base, 2);
    const p2 = await store.fetchAfter(p1.at(-1)!.globalId, 10);
    expect(p1).toHaveLength(2);
    expect(p2).toHaveLength(3);
    expect(p2[0]!.globalId).toBeGreaterThan(p1[1]!.globalId);

    expect(await store.get("proj")).toBe(0);
    await store.save("proj", 41);
    await store.save("proj", 42);
    expect(await store.get("proj")).toBe(42);
  });

  it("streamAll: backfill, live via LISTEN/NOTIFY, graceful abort", async () => {
    const before = (await store.fetchAfter(0, 0)).length;
    const ac = new AbortController();
    const got: DomainEvent[] = [];
    const done = (async () => {
      for await (const e of store.streamAll({ signal: ac.signal })) got.push(e);
    })();

    await new Promise((r) => setTimeout(r, 150));
    expect(got).toHaveLength(before);

    const u = newUser();
    u.register("live", "L");
    const t0 = Date.now();
    await repo().save(u);
    while (got.length === before && Date.now() - t0 < 5000)
      await new Promise((r) => setTimeout(r, 5));
    expect(got.at(-1)!.aggregateId).toBe(u.id);

    ac.abort();
    await done; // must terminate
  });

  it("advisory lock: one leader, handover after release", async () => {
    const a = new PgAdvisoryLock(pool, "projector");
    const b = new PgAdvisoryLock(pool, "projector");
    expect(await a.tryAcquire()).toBe(true);
    expect(await b.tryAcquire()).toBe(false);
    await a.release();
    expect(await b.tryAcquire()).toBe(true);
    await b.release();
    await b.release(); // idempotent
  });

  it("concurrent updates on one aggregate lose nothing", async () => {
    const id = crypto.randomUUID();
    const r = new Repository(store, User, {
      conflictStrategy: retryOnConflict({ maxAttempts: 100, initialDelayMs: 2, maxDelayMs: 20 }),
    });
    await r.update(id, (u) => u.register("a", "A"), { createIfMissing: true });
    const N = 15;
    await Promise.all(
      Array.from({ length: N }, (_, i) => r.update(id, (u) => u.changeEmail(`e${i}`))),
    );
    const events = await store.load(id);
    expect(events.map((e) => e.aggregateVersion)).toEqual(
      Array.from({ length: N + 1 }, (_, i) => i + 1),
    );
  });

  it("PII: sealed at rest, DSAR export, provable erasure with wrapped keys + pg ledger", async () => {
    const keys = new WrappedKeyRing(
      new PgKeyRing(pool),
      await AesGcmWrapper.create(crypto.getRandomValues(new Uint8Array(32))),
    );
    const ledger = new PgErasureLedger(pool);
    const pii = new PiiEventStore(store, User.events, new PiiAnonymizer(keys), { ledger });
    const r = new Repository(pii, User);

    const piiId = crypto.randomUUID();
    const u = newUser();
    u.register("ann@x.io", "Ann", piiId);
    await r.save(u);

    const { rows } = await pool.query(
      `SELECT payload::text AS p FROM events WHERE aggregate_id = $1`,
      [u.id],
    );
    expect(rows[0].p).not.toContain("ann@x.io");
    expect((await r.load(u.id)).email).toBe("ann@x.io");

    const doc = JSON.parse(await new SubjectExporter(pii).exportJson(piiId));
    expect(doc.aggregates[0].events[0].payload.email).toBe("ann@x.io");

    // KEK rotation keeps data readable
    await keys.rotate(await AesGcmWrapper.create(crypto.getRandomValues(new Uint8Array(32))));
    expect((await r.load(u.id)).email).toBe("ann@x.io");

    u.requestErasure(piiId);
    await r.save(u);
    const proof = await new ErasureVerifier(pii, keys, ledger).verify(piiId);
    expect(proof).toMatchObject({ keyForgotten: true, eventsUnrecoverable: true });
    await checkShredChain(await ledger.entries());
    await expect(store.fetchByPiiId(crypto.randomUUID())).rejects.toBeInstanceOf(
      SubjectNotFoundError,
    );
  });

  it("tenant isolation with row-level security (strict)", async () => {
    const admin = new pg.Pool({ connectionString: DSN });
    await admin.query(
      `DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='es_app') THEN CREATE ROLE es_app LOGIN PASSWORD 'pw'; END IF; END $$`,
    );
    await admin.query(
      `GRANT USAGE ON SCHEMA public TO es_app; GRANT ALL ON ALL TABLES IN SCHEMA public TO es_app; GRANT ALL ON ALL SEQUENCES IN SCHEMA public TO es_app`,
    );
    await store.migrate({ strictTenantIsolation: true });

    const url = new URL(DSN!);
    url.username = "es_app";
    url.password = "pw";
    const appPool = new pg.Pool({ connectionString: url.toString() });
    const app = new PgStore(appPool, { actorTracking: true, piiTracking: true });
    const [t1, t2] = [crypto.randomUUID(), crypto.randomUUID()];
    const r = () => new Repository(app, User);

    const u = newUser();
    u.register("t1", "T1");
    await r().save(u, { tenantId: t1 });

    await expect(app.load(u.id, { tenantId: t2 })).rejects.toBeInstanceOf(AggregateNotFoundError);
    expect(await app.load(u.id, { tenantId: t1 })).toHaveLength(1);
    expect(await app.fetchAfter(0, 0)).toHaveLength(0); // strict: no scope → no rows
    expect(await app.fetchAfter(0, 0, { allTenants: true })).toHaveLength(0); // ...and allTenants doesn't help
    await store.grantTenantBypass("es_app"); // platform-wide readers connect as a BYPASSRLS role
    const bypass = new pg.Pool({ connectionString: url.toString() }); // fresh connections pick up the attribute
    expect((await new PgStore(bypass).fetchAfter(0, 0)).length).toBeGreaterThan(0);
    await store.revokeTenantBypass("es_app");
    await bypass.end();

    await appPool.end();
    await admin.end();
  });
});
