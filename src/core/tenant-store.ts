import { PiiLookupUnsupportedError } from "./errors.js";
import type { DomainEvent } from "./event.js";
import type { PiiLookup } from "./pii-lookup.js";
import type { EventStore, StoreOptions } from "./store.js";

/** An EventStore bound to one tenant: every call carries `tenantId`, so call sites can't forget it. */
export class TenantScopedStore implements EventStore, PiiLookup {
  constructor(
    private readonly store: EventStore,
    readonly tenantId: string,
  ) {}

  #bind(opts?: StoreOptions): StoreOptions {
    return { ...opts, tenantId: this.tenantId };
  }

  commit(events: DomainEvent[], expectedVersion: number, opts?: StoreOptions) {
    return this.store.commit(events, expectedVersion, this.#bind(opts));
  }
  load(id: string, opts?: StoreOptions) {
    return this.store.load(id, this.#bind(opts));
  }
  fetchAfter(lastId: number, limit: number, opts?: StoreOptions) {
    return this.store.fetchAfter(lastId, limit, this.#bind(opts));
  }
  streamAll(opts?: StoreOptions) {
    return this.store.streamAll(this.#bind(opts));
  }
  async fetchByPiiId(piiId: string, opts?: StoreOptions) {
    if (!isPiiLookup(this.store)) throw new PiiLookupUnsupportedError();
    return this.store.fetchByPiiId(piiId, this.#bind(opts));
  }
}

export function isPiiLookup(x: unknown): x is PiiLookup {
  return typeof (x as PiiLookup)?.fetchByPiiId === "function";
}
