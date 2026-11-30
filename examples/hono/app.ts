/**
 * es-light behind Hono: commands go through a Repository, an async projector
 * builds the read model, and EventNotifier gives read-your-writes for the
 * one request that needs it. Swap MemoryStore for PgStore in `createApp`'s
 * caller and nothing else changes.
 */
import { Hono } from "hono";
import {
  BaseAggregate,
  Dispatcher,
  type DomainEvent,
  defineEvent,
  EsError,
  EventNotifier,
  type EventOf,
  type EventStore,
  type KeyRing,
  notifierListener,
  PiiAnonymizer,
  PiiEventStore,
  projector,
  Repository,
  reactor,
  retryOnConflict,
  TenantScopedStore,
} from "../../src/core/index.js";

// ── domain ──────────────────────────────────────────────────────────────
const Registered = defineEvent<{ email: string; name: string }>()("user.registered", {
  pii: ["email", "name"],
});
const EmailChanged = defineEvent<{ email: string }>()("user.email_changed", { pii: ["email"] });

class User extends BaseAggregate<EventOf<typeof Registered | typeof EmailChanged>> {
  static readonly events = [Registered, EmailChanged];

  email = "";
  name = "";

  apply(e: EventOf<typeof Registered | typeof EmailChanged>) {
    if (e.name === "user.registered") ({ email: this.email, name: this.name } = e.payload);
    else this.email = e.payload.email;
  }

  register(email: string, name: string) {
    if (this.version > 0) throw new HttpError(409, "user already registered");
    if (!email.includes("@")) throw new HttpError(422, "invalid email");
    this.recordThat(Registered, { email, name }, { piiId: this.id });
  }

  changeEmail(email: string) {
    if (!email.includes("@")) throw new HttpError(422, "invalid email");
    if (email === this.email) return; // idempotent
    this.recordThat(EmailChanged, { email }, { piiId: this.id });
  }
}

class HttpError extends EsError {
  constructor(
    override readonly status: 409 | 422,
    message: string,
  ) {
    super(message);
  }
}

// ── read model ──────────────────────────────────────────────────────────
interface UserView {
  id: string;
  email: string;
  name: string;
  version: number;
}

// ── composition ─────────────────────────────────────────────────────────
export interface AppDeps {
  store: EventStore;
  keys: KeyRing;
  /** Cloudflare Workers: `(p) => c.executionCtx.waitUntil(p)` is per-request, so pass a router-level hook if you need it. */
  waitUntil?: (p: Promise<unknown>) => void;
}

export function createApp({ store, keys, waitUntil }: AppDeps) {
  // Reads decrypt PII on the way out; the log itself only ever holds ciphertext.
  const piiStore = new PiiEventStore(store, User.events, new PiiAnonymizer(keys));

  const views = new Map<string, UserView>();
  const notifier = new EventNotifier();
  const dispatcher = new Dispatcher({ waitUntil });
  dispatcher.subscribe(
    "user.*",
    projector((e) => {
      const p = e.payload as { email?: string; name?: string };
      const prev = views.get(e.aggregateId);
      views.set(e.aggregateId, {
        id: e.aggregateId,
        email: p.email ?? prev?.email ?? "",
        name: p.name ?? prev?.name ?? "",
        version: e.aggregateVersion,
      });
    }),
  );
  dispatcher.subscribe("*", notifierListener(notifier)); // after the projectors it guards
  dispatcher.subscribe(
    "user.registered",
    reactor((e) => console.log("welcome mail →", (e.payload as any).email)),
  );

  /** Tails the log (in a real app: one leader, via an AdvisoryLock + Checkpointer). */
  const abort = new AbortController();
  void (async () => {
    for await (const e of piiStore.streamAll({ signal: abort.signal }))
      await dispatcher.dispatch(e);
  })();

  const repoFor = (tenantId?: string) =>
    new Repository(tenantId ? new TenantScopedStore(piiStore, tenantId) : piiStore, User, {
      conflictStrategy: retryOnConflict(),
    });

  // ── http ──────────────────────────────────────────────────────────────
  const app = new Hono<{ Variables: { repo: Repository<User> } }>();

  app.onError((err, c) => {
    if (err instanceof EsError) {
      return c.json({ error: err.message }, err.status as 404 | 409 | 410 | 422 | 500);
    }
    console.error(err);
    return c.json({ error: "internal error" }, 500);
  });

  // Multi-tenancy: one header, one scoped repository — handlers can't forget the tenant.
  app.use("*", async (c, next) => {
    c.set("repo", repoFor(c.req.header("x-tenant-id")));
    await next();
  });

  app.post("/users", async (c) => {
    const { email, name } = await c.req.json<{ email: string; name: string }>();
    const id = crypto.randomUUID();
    const user = new User();
    user.id = id;
    user.register(email, name);
    await c.var.repo.save(user);
    await notifier.waitFor(id, user.version, AbortSignal.timeout(2000)); // read-your-writes
    return c.json(views.get(id), 201);
  });

  app.put("/users/:id/email", async (c) => {
    const id = c.req.param("id");
    const { email } = await c.req.json<{ email: string }>();
    let version = 0;
    await c.var.repo.update(id, (u) => {
      u.changeEmail(email);
      version = u.version;
    });
    await notifier.waitFor(id, version, AbortSignal.timeout(2000));
    return c.json(views.get(id));
  });

  app.get("/users/:id", (c) => {
    const view = views.get(c.req.param("id"));
    return view ? c.json(view) : c.json({ error: "not found" }, 404);
  });

  return Object.assign(app, { stop: () => abort.abort(), views, dispatcher });
}

export type { DomainEvent };
