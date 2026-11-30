import { describe, expect, it } from "vitest";
import {
  BaseAggregate,
  Dispatcher,
  defineEvent,
  type EventOf,
  indexEvents,
  loadFromHistory,
  PiiAnonymizer,
  PiiEventStore,
  projector,
  Repository,
} from "../src/core/index.js";
import { MemoryKeyRing, MemoryStore } from "../src/memstore/index.js";
import { EmailChanged, newUser, Registered, User } from "./fixtures.js";

describe("replay", () => {
  it("rebuilds state and version from history, in order, including non-contiguous load via new instance", async () => {
    const store = new MemoryStore();
    const repo = new Repository(store, User);
    const u = newUser();
    u.register("a@x.io", "A");
    for (let i = 0; i < 10; i++) u.changeEmail(`e${i}@x.io`);
    await repo.save(u);

    const a = await repo.load(u.id);
    const b = await repo.load(u.id);
    expect(a).not.toBe(b);
    expect(a).toMatchObject({ email: "e9@x.io", name: "A", version: 11 });
    expect(a.getUncommittedEvents()).toHaveLength(0); // replay records nothing
  });

  it("fails loudly on an event name the aggregate doesn't know", async () => {
    const store = new MemoryStore();
    const u = newUser();
    u.register("a", "A");
    await new Repository(store, User).save(u);

    class Narrow extends BaseAggregate<EventOf<typeof EmailChanged>> {
      static readonly events = [EmailChanged];
      apply() {}
    }
    await expect(new Repository(store, Narrow).load(u.id)).rejects.toThrow(
      /no event registered for "user.registered"/,
    );
  });

  it("wraps apply errors with the event name and keeps the cause", async () => {
    const store = new MemoryStore();
    const u = newUser();
    u.register("a", "A");
    await new Repository(store, User).save(u);

    class Strict extends BaseAggregate<EventOf<typeof Registered>> {
      static readonly events = [Registered];
      apply() {
        throw new Error("invariant");
      }
    }
    const err = await new Repository(store, Strict).load(u.id).catch((e) => e);
    expect(err.message).toBe('es: replay "user.registered"');
    expect(err.cause.message).toBe("invariant");
  });

  it("decode upcasts old schema versions during replay", async () => {
    const V1toV2 = defineEvent<{ fullName: string }>()("person.named", {
      decode: (p: any, v) => (v === 1 ? { fullName: `${p.first} ${p.last}` } : p),
    });
    class Person extends BaseAggregate<EventOf<typeof V1toV2>> {
      static readonly events = [V1toV2];
      fullName = "";
      apply(e: EventOf<typeof V1toV2>) {
        this.fullName = e.payload.fullName;
      }
    }
    const store = new MemoryStore();
    const id = crypto.randomUUID();
    const p = new Person();
    p.id = id;
    p.recordThat(V1toV2, { first: "Ada", last: "L" } as any, { eventVersion: 1 }); // legacy payload shape
    p.recordThat(V1toV2, { fullName: "Ada Lovelace" }, { eventVersion: 2 });
    await store.commit(p.getUncommittedEvents(), 0);

    expect((await new Repository(store, Person).load(id)).fullName).toBe("Ada Lovelace");
    // and a failing decode surfaces as a replay error
    const bad = defineEvent<{ fullName: string }>()("person.named", {
      decode: () => {
        throw new Error("schema");
      },
    });
    class Bad extends BaseAggregate<EventOf<typeof bad>> {
      static readonly events = [bad];
      apply() {}
    }
    await expect(new Repository(store, Bad).load(id)).rejects.toThrow(/decode payload/);
  });

  it("duplicate event names are rejected up front", () => {
    expect(() => indexEvents([Registered, Registered])).toThrow(/defined twice/);
  });

  it("replay is stable across a PII-sealed store, and mutating loaded events can't corrupt history", async () => {
    const raw = new MemoryStore();
    const store = new PiiEventStore(raw, User.events, new PiiAnonymizer(new MemoryKeyRing()));
    const repo = new Repository(store, User);
    const piiId = crypto.randomUUID();
    const u = newUser();
    u.register("ann@x.io", "Ann", piiId);
    await repo.save(u);

    const events = await store.load(u.id);
    events[0]!.payload.email = "hacked";
    expect((await repo.load(u.id)).email).toBe("ann@x.io");
    const rawEvents = await raw.load(u.id);
    rawEvents[0]!.payload = null;
    expect((await raw.load(u.id))[0]!.payload).not.toBeNull();
  });

  it("projection rebuild: replaying the global stream through a dispatcher reproduces the read model", async () => {
    const store = new MemoryStore();
    const repo = new Repository(store, User);
    const ids = [newUser(), newUser()];
    ids.forEach((u, i) => {
      u.register(`u${i}`, "N");
      u.changeEmail(`u${i}-b`);
    });
    for (const u of ids) await repo.save(u);

    const build = async () => {
      const view = new Map<string, string>();
      const d = new Dispatcher();
      d.subscribe(
        "user.*",
        projector((e) => void view.set(e.aggregateId, e.payload.email)),
      );
      for (const e of await store.fetchAfter(0, 0)) await d.dispatch(e);
      return view;
    };
    const [v1, v2] = [await build(), await build()];
    expect(v1).toEqual(v2);
    expect([...v1.values()].sort()).toEqual(["u0-b", "u1-b"]);
  });

  it("loadFromHistory sets version from the stored aggregateVersion", () => {
    const u = new User();
    loadFromHistory(
      u,
      [
        {
          name: "user.registered",
          payload: { email: "a", name: "b" },
          version: 1,
          aggregateVersion: 7,
        } as any,
      ],
      indexEvents(User.events),
    );
    expect(u.version).toBe(7);
  });
});
