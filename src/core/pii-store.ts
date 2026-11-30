import { type EventDef, type EventIndex, indexEvents } from "./define-event.js";
import type { ErasureLedger } from "./erasure-ledger.js";
import { PiiLookupUnsupportedError } from "./errors.js";
import type { DomainEvent } from "./event.js";
import type { PiiAnonymizer } from "./pii.js";
import type { PiiLookup } from "./pii-lookup.js";
import type { EventStore, StoreOptions } from "./store.js";
import { isPiiLookup } from "./tenant-store.js";

export interface PiiEventStoreOptions {
  /** Append a tamper-evident record each time an erasure is carried out. */
  ledger?: ErasureLedger;
}

/**
 * EventStore decorator: seals PII fields on commit, opens them on every read.
 * Events whose spec has `requestsErasure` forget their subject's key once
 * committed (and are written to the ledger, if one is configured).
 */
export class PiiEventStore implements EventStore, PiiLookup {
  readonly #ledger?: ErasureLedger;
  readonly #events: EventIndex;

  /** @param events every event definition that may pass through this store (spread each aggregate's `static events`). */
  constructor(
    private readonly store: EventStore,
    events: readonly EventDef<any, any>[],
    private readonly anonymizer: PiiAnonymizer,
    options: PiiEventStoreOptions = {},
  ) {
    this.#ledger = options.ledger;
    this.#events = indexEvents(events);
  }

  async commit(events: DomainEvent[], expectedVersion: number, opts?: StoreOptions) {
    for (const e of events) await this.anonymizer.seal(e, this.#events.get(e.name));

    await this.store.commit(events, expectedVersion, opts);

    for (const e of events) {
      if (e.piiId == null || !this.#events.get(e.name)?.requestsErasure) continue;
      await this.anonymizer.forget(e.piiId);
      await this.#ledger?.append(e.piiId, new Date(), e.globalId);
    }
  }

  async #openAll(events: DomainEvent[]) {
    return Promise.all(events.map((e) => this.anonymizer.open(e)));
  }

  async fetchByPiiId(piiId: string, opts?: StoreOptions) {
    if (!isPiiLookup(this.store)) throw new PiiLookupUnsupportedError();
    return this.#openAll(await this.store.fetchByPiiId(piiId, opts));
  }

  async load(id: string, opts?: StoreOptions) {
    return this.#openAll(await this.store.load(id, opts));
  }

  async fetchAfter(lastId: number, limit: number, opts?: StoreOptions) {
    return this.#openAll(await this.store.fetchAfter(lastId, limit, opts));
  }

  async *streamAll(opts?: StoreOptions): AsyncGenerator<DomainEvent> {
    for await (const e of this.store.streamAll(opts)) yield await this.anonymizer.open(e);
  }
}
