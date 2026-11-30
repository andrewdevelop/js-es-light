# js-es-light

TypeScript port of [go-es-light](https://github.com/andrewdevelop/go-es-light): a small event-sourcing
library — aggregates, an event store, an optional Postgres backend, no message broker — with the
GDPR toolkit (crypto-shredding, DSAR export, provable erasure). Built to sit behind [Hono](https://hono.dev).

- `js-es-light` — runtime-agnostic core. Only Web APIs (`crypto.subtle`, `AbortSignal`), so it runs on Node ≥ 20, Bun, Deno and Workers.
- `js-es-light/memstore` — in-memory store, key ring, ledger, lock (tests/examples).
- `js-es-light/pgstore` — Postgres via `pg` (optional peer dependency): optimistic concurrency under a transaction-scoped advisory lock, `streamAll` via LISTEN/NOTIFY + polling, advisory-lock leader election, row-level-security tenant isolation, `migrate()` from an empty database.

## Quick start

```ts
import { BaseAggregate, Repository, defineEvent, retryOnConflict, type EventOf } from "js-es-light";
import { MemoryStore } from "js-es-light/memstore";

// Events are values: name, payload type and store behaviour in one place.
const Registered = defineEvent<{ email: string }>()("user.registered", { pii: ["email"] });
const EmailChanged = defineEvent<{ email: string }>()("user.email_changed", { pii: ["email"] });

class User extends BaseAggregate<EventOf<typeof Registered | typeof EmailChanged>> {
  static readonly events = [Registered, EmailChanged];   // what replay may encounter

  email = "";
  apply(e: EventOf<typeof Registered | typeof EmailChanged>) {   // pure state change, no validation
    this.email = e.payload.email;
  }
  changeEmail(email: string) {                                    // invariants here, then record
    this.recordThat(EmailChanged, { email });
  }
}

const users = new Repository(new MemoryStore(), User, { conflictStrategy: retryOnConflict() });

await users.update(id, (u) => u.changeEmail("new@x.io"));   // load → mutate → save, retried on conflict
```

`recordThat(def, payload)` is typed: the payload must match the event definition, and `pii` may only name payload keys. There is no separate registry — `static events` replaces it (a `PiiEventStore` takes the flat list: `[...User.events, ...Order.events]`). Optional envelope data goes in
the third argument: `{ eventVersion, occurredAt, eventId, actor, piiId, metadata }`.

## With Hono

See [`examples/hono`](examples/hono/app.ts) (`npm run example:hono`). The pattern:

- **Errors → HTTP.** Every library error extends `EsError` with a `status` (`ConcurrencyConflictError` 409, `AggregateNotFoundError` 404, …), so `app.onError` is one line.
- **Tenants.** A middleware builds `new TenantScopedStore(store, tenantId)` per request; handlers can't forget the tenant.
- **Read-your-writes.** Save, then `await notifier.waitFor(id, aggregate.version, AbortSignal.timeout(2000))` before responding; every other reader gets the async read model.
- **Cancellation.** Every store call takes `{ signal }` — pass `c.req.raw.signal`.
- **Workers.** `new Dispatcher({ waitUntil })` hands reactor promises to the platform so they outlive the response.

## Differences from the Go version

| Go | TypeScript |
| --- | --- |
| `context.Context` | `AbortSignal` in `StoreOptions.signal` |
| `chan *DomainEvent` + `chan error` | `AsyncIterable<DomainEvent>`; errors throw from the iterator |
| `errors.Is(err, es.ErrX)` | `err instanceof XError` (or `isError(err, XError)` to look through `cause`) |
| `uuid.UUID`, `uint64` | `string`, `number` (safe to 2⁵³) |
| Event structs + `EventRegistry` factories (needed to decode JSON into structs) | no registry: `defineEvent` values with `{ pii, requestsErasure, decode? }`; `decode` is where you plug zod `parse` / upcasting |
| `ContainsPersonalData` / `RequestsErasure` interfaces | `defineEvent(name, { pii, requestsErasure })` |
| goroutine Reactors | detached promises (optionally `waitUntil`) |
| functional options | options objects |
| `json.RawMessage` payloads | parsed JSON objects |

Wire formats follow the Go implementation: the Postgres schema, the PII ciphertext layout
(`base64(nonce ‖ AES-256-GCM ciphertext+tag)`), the wrapped-key blob, and the erasure-ledger hash input.
That is by construction, **not cross-tested** against a Go binary — verify before sharing a database between the two.

Not ported: `examples/ledger` (the Go example exercising every feature — the tests cover the same ground).

## Tests

```sh
npm test                                   # core + memstore + Hono example
docker run -d -e POSTGRES_PASSWORD=pw -e POSTGRES_DB=es -p 55432:5432 postgres:16-alpine
ES_PG_DSN=postgres://postgres:pw@localhost:55432/es npm test   # + pgstore integration (drops schema public!)
```
