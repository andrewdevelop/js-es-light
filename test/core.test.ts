import { describe, expect, it, vi } from "vitest";
import {
  AggregateNotFoundError,
  ConcurrencyConflictError,
  Dispatcher,
  type DomainEvent,
  EventNotifier,
  GLOBAL_TENANT_ID,
  isError,
  notifierListener,
  projector,
  Repository,
  reactor,
  retryOnConflict,
  TenantScopedStore,
} from "../src/core/index.js";
import { MemoryStore } from "../src/memstore/index.js";
import { EmailChanged, newUser, User } from "./fixtures.js";

const repoOf = (store = new MemoryStore(), opts = {}) => new Repository(store, User, opts);

describe("aggregate", () => {
  it("records versioned events with defaults", () => {
    const u = newUser();
    u.register("a@x.io", "Ann");
    u.changeEmail("b@x.io");
    const [e1, e2] = u.getUncommittedEvents();
    expect(u.version).toBe(2);
    expect(e1).toMatchObject({
      name: "user.registered",
      aggregateVersion: 1,
      version: 1,
      aggregateId: u.id,
    });
    expect(e2!.aggregateVersion).toBe(2);
    expect(e1!.id).not.toBe(e2!.id);
    expect(e1!.tenantId).toBe(GLOBAL_TENANT_ID);
  });

  it("honours record options", () => {
    const u = newUser();
    const when = new Date("2020-01-01T00:00:00Z");
    const id = crypto.randomUUID();
    u.recordThat(
      EmailChanged,
      { email: "x" },
      {
        eventVersion: 2,
        occurredAt: when,
        eventId: id,
        actor: { id: "a", type: "admin" },
        metadata: { ip: "1.1.1.1" },
      },
    );
    expect(u.getUncommittedEvents()[0]).toMatchObject({
      version: 2,
      occurredAt: when,
      id,
      actorId: "a",
      actorType: "admin",
      metadata: { ip: "1.1.1.1" },
    });
  });

  it("rolls the version back when apply throws", () => {
    const u = newUser();
    expect(() => u.recordThat({ name: "nope" } as any, {})).toThrow();
    expect(u.version).toBe(0);
    expect(u.getUncommittedEvents()).toHaveLength(0);
  });
});

describe("repository", () => {
  it("round-trips an aggregate", async () => {
    const repo = repoOf();
    const u = newUser();
    u.register("a@x.io", "Ann");
    u.changeEmail("b@x.io");
    await repo.save(u);
    expect(u.getUncommittedEvents()).toHaveLength(0);

    const loaded = await repo.load(u.id);
    expect(loaded).toMatchObject({ email: "b@x.io", name: "Ann", version: 2 });
  });

  it("throws AggregateNotFoundError", async () => {
    await expect(repoOf().load(crypto.randomUUID())).rejects.toBeInstanceOf(AggregateNotFoundError);
  });

  it("detects a stale writer", async () => {
    const repo = repoOf();
    const u = newUser();
    u.register("a@x.io", "Ann");
    await repo.save(u);

    const a = await repo.load(u.id);
    const b = await repo.load(u.id);
    a.changeEmail("a2@x.io");
    b.changeEmail("b2@x.io");
    await repo.save(a);
    await expect(repo.save(b)).rejects.toBeInstanceOf(ConcurrencyConflictError);
  });

  it("update creates when asked and fails on missing otherwise", async () => {
    const repo = repoOf();
    const id = crypto.randomUUID();
    await expect(repo.update(id, (u) => u.register("a", "b"))).rejects.toBeInstanceOf(
      AggregateNotFoundError,
    );
    await repo.update(id, (u) => u.register("a", "b"), { createIfMissing: true });
    expect((await repo.load(id)).email).toBe("a");
  });

  it("update retries on conflict until it wins — no lost updates", async () => {
    const store = new MemoryStore();
    const repo = repoOf(store, {
      conflictStrategy: retryOnConflict({ maxAttempts: 50, initialDelayMs: 1, maxDelayMs: 2 }),
    });
    const id = crypto.randomUUID();
    await repo.update(id, (u) => u.register("a", "b"), { createIfMissing: true });

    const hook = vi.fn();
    const racing = repoOf(store, {
      conflictStrategy: retryOnConflict({ maxAttempts: 50, initialDelayMs: 1, maxDelayMs: 2 }),
      onConflict: hook,
    });
    const N = 25;
    await Promise.all(
      Array.from({ length: N }, (_, i) =>
        racing.update(id, async (u) => {
          await new Promise((r) => setTimeout(r, Math.random() * 3)); // widen the race window
          u.changeEmail(`e${i}`);
        }),
      ),
    );
    expect((await repo.load(id)).version).toBe(1 + N);
    expect(hook).toHaveBeenCalled();
  });

  it("gives up after maxAttempts, still a ConcurrencyConflictError", async () => {
    const store = new MemoryStore();
    const repo = repoOf(store);
    const id = crypto.randomUUID();
    await repo.update(id, (u) => u.register("a", "b"), { createIfMissing: true });

    await expect(
      repo.update(
        id,
        async (u) => {
          await repoOf(store).update(id, (x) => x.changeEmail("sneaky")); // always beat us
          u.changeEmail("mine");
        },
        { conflictStrategy: retryOnConflict({ maxAttempts: 3, initialDelayMs: 1, jitter: false }) },
      ),
    ).rejects.toSatisfy(
      (e) => isError(e, ConcurrencyConflictError) && /giving up after 3/.test(e.message),
    );
  });
});

describe("dispatcher", () => {
  const ev = (name: string): DomainEvent =>
    ({ name, aggregateId: "a", aggregateVersion: 1 }) as DomainEvent;

  it("runs projectors in registration order and matches patterns", async () => {
    const d = new Dispatcher();
    const seen: string[] = [];
    d.subscribe(
      "user.*",
      projector(() => void seen.push("prefix")),
    );
    d.subscribe(
      "user.registered",
      projector(async () => void seen.push("exact")),
    );
    d.subscribe(
      "*",
      projector(() => void seen.push("all")),
    );
    d.subscribe(
      "order.*",
      projector(() => void seen.push("never")),
    );
    await d.dispatch(ev("user.registered"));
    expect(seen).toEqual(["prefix", "exact", "all"]);
  });

  it("stops the projector chain on error but still fires reactors", async () => {
    const onReactorError = vi.fn();
    const d = new Dispatcher({ onReactorError });
    const fx = vi.fn();
    const later = vi.fn();
    d.subscribe(
      "*",
      projector(() => {
        throw new Error("boom");
      }),
    );
    d.subscribe("*", projector(later));
    d.subscribe("*", reactor(fx));
    d.subscribe(
      "*",
      reactor(() => {
        throw new Error("mail down");
      }),
    );
    await expect(d.dispatch(ev("x"))).rejects.toThrow("boom");
    await new Promise((r) => setTimeout(r, 5));
    expect(later).not.toHaveBeenCalled();
    expect(fx).toHaveBeenCalledOnce();
    expect(onReactorError).toHaveBeenCalledOnce();
  });

  it("handleSideEffects(false) mutes reactors; waitUntil receives them", async () => {
    const waitUntil = vi.fn();
    const d = new Dispatcher({ waitUntil });
    const fx = vi.fn();
    d.subscribe("*", reactor(fx));
    d.handleSideEffects(false);
    await d.dispatch(ev("x"));
    expect(fx).not.toHaveBeenCalled();
    d.handleSideEffects(true);
    await d.dispatch(ev("x"));
    expect(waitUntil).toHaveBeenCalledOnce();
  });
});

describe("EventNotifier", () => {
  const at = (id: string, v: number) => ({ aggregateId: id, aggregateVersion: v }) as DomainEvent;

  it("resolves immediately if already projected, and only wakes satisfied waiters", async () => {
    const n = new EventNotifier();
    n.notify(at("a", 2));
    await n.waitFor("a", 2);

    let woke3 = false;
    const w3 = n.waitFor("a", 3).then(() => (woke3 = true));
    n.notify(at("b", 9)); // unrelated aggregate
    await Promise.resolve();
    expect(woke3).toBe(false);
    n.notify(at("a", 3));
    await w3;
    expect(woke3).toBe(true);
  });

  it("supports abort", async () => {
    const n = new EventNotifier();
    const ac = new AbortController();
    const p = n.waitFor("a", 1, ac.signal);
    ac.abort(new Error("gone"));
    await expect(p).rejects.toThrow("gone");
  });

  it("is wired through the dispatcher after projectors", async () => {
    const d = new Dispatcher();
    const n = new EventNotifier();
    const order: string[] = [];
    d.subscribe(
      "*",
      projector(async () => {
        await new Promise((r) => setTimeout(r, 2));
        order.push("read-model");
      }),
    );
    d.subscribe("*", notifierListener(n));
    const waited = n.waitFor("a", 1).then(() => order.push("woke"));
    await d.dispatch({ ...at("a", 1), name: "x" });
    await waited;
    expect(order).toEqual(["read-model", "woke"]);
  });
});

describe("memstore + tenants", () => {
  it("isolates tenants, shares global events, and streams backlog + live", async () => {
    const store = new MemoryStore();
    const [t1, t2] = [crypto.randomUUID(), crypto.randomUUID()];
    const r1 = new Repository(new TenantScopedStore(store, t1), User);
    const r2 = new Repository(new TenantScopedStore(store, t2), User);

    const u = newUser();
    u.register("a", "A");
    await r1.save(u);
    await expect(r2.load(u.id)).rejects.toBeInstanceOf(AggregateNotFoundError);
    expect((await r1.load(u.id)).email).toBe("a");

    const g = newUser();
    g.register("global", "G");
    await new Repository(store, User).save(g);
    expect((await r1.load(g.id)).email).toBe("global");
    expect((await r2.load(g.id)).email).toBe("global");

    const ac = new AbortController();
    const got: string[] = [];
    const done = (async () => {
      for await (const e of store.streamAll({ tenantId: t1, signal: ac.signal }))
        got.push(e.name + e.aggregateVersion);
    })();
    const live = newUser();
    live.register("l", "L");
    await store.commit(live.getUncommittedEvents(), 0, { tenantId: t2 }); // other tenant: filtered out
    const mine = newUser();
    mine.register("m", "M");
    await store.commit(mine.getUncommittedEvents(), 0, { tenantId: t1 });
    await new Promise((r) => setTimeout(r, 5));
    ac.abort();
    await done;
    expect(got).toEqual(["user.registered1", "user.registered1", "user.registered1"]); // t1 + global + live t1
    expect(await store.fetchAfter(0, 2)).toHaveLength(2);
  });

  it("checkpoints", async () => {
    const s = new MemoryStore();
    expect(await s.get("p")).toBe(0);
    await s.save("p", 7);
    expect(await s.get("p")).toBe(7);
  });
});
