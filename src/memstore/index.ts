import {
  type AdvisoryLock,
  AggregateNotFoundError,
  type Checkpointer,
  ConcurrencyConflictError,
  type DomainEvent,
  type ErasureLedger,
  type EventStore,
  GENESIS_HASH,
  GLOBAL_TENANT_ID,
  type KeyRing,
  type KeyRingLister,
  type PiiLookup,
  type ShredRecord,
  type StoreOptions,
  SubjectNotFoundError,
  shredRecordHash,
} from "../core/index.js";

const visible = (e: DomainEvent, tenantId: string | undefined) =>
  tenantId === undefined || e.tenantId === tenantId || e.tenantId === GLOBAL_TENANT_ID;

/**
 * In-memory EventStore + Checkpointer + PiiLookup, for tests and examples.
 * Single-process only. `commit` is synchronous inside, so the version check
 * and the append are atomic with respect to other async callers.
 */
export class MemoryStore implements EventStore, Checkpointer, PiiLookup {
  readonly #all: DomainEvent[] = [];
  readonly #byAggregate = new Map<string, DomainEvent[]>();
  readonly #byPii = new Map<string, DomainEvent[]>();
  readonly #checkpoints = new Map<string, number>();
  readonly #wakeups = new Set<() => void>();
  #nextGlobalId = 0;

  async commit(events: DomainEvent[], expectedVersion: number, opts?: StoreOptions) {
    if (events.length === 0) return;

    if (opts?.tenantId !== undefined) {
      for (const e of events) if (e.tenantId === GLOBAL_TENANT_ID) e.tenantId = opts.tenantId;
    }

    const first = events[0]!;
    const key = `${first.tenantId}/${first.aggregateId}`;
    const current = this.#byAggregate.get(key) ?? [];
    const currentVersion = current.at(-1)?.aggregateVersion ?? 0;
    if (currentVersion !== expectedVersion) throw new ConcurrencyConflictError();

    for (const e of events) {
      e.globalId = ++this.#nextGlobalId;
      // Keep our own copy: later mutation by the caller must not rewrite history.
      const stored = { ...e };
      this.#all.push(stored);
      current.push(stored);
      if (e.piiId != null) {
        const list = this.#byPii.get(e.piiId) ?? [];
        list.push(stored);
        this.#byPii.set(e.piiId, list);
      }
    }
    this.#byAggregate.set(key, current);
    for (const wake of [...this.#wakeups]) wake();
  }

  async load(id: string, opts?: StoreOptions) {
    const tenant = opts?.tenantId ?? GLOBAL_TENANT_ID;
    let events = this.#byAggregate.get(`${tenant}/${id}`) ?? [];
    if (events.length === 0 && opts?.tenantId !== undefined) {
      events = this.#byAggregate.get(`${GLOBAL_TENANT_ID}/${id}`) ?? [];
    }
    if (events.length === 0) throw new AggregateNotFoundError();
    return events.map((e) => ({ ...e }));
  }

  async fetchAfter(lastId: number, limit: number, opts?: StoreOptions) {
    const out: DomainEvent[] = [];
    for (const e of this.#all) {
      if (e.globalId <= lastId || !visible(e, opts?.tenantId)) continue;
      out.push({ ...e });
      if (limit > 0 && out.length >= limit) break;
    }
    return out;
  }

  async *streamAll(opts?: StoreOptions): AsyncGenerator<DomainEvent> {
    const signal = opts?.signal;
    let cursor = 0; // index into #all — it is append-only

    while (!signal?.aborted) {
      while (cursor < this.#all.length) {
        const e = this.#all[cursor++]!;
        if (visible(e, opts?.tenantId)) yield { ...e };
        if (signal?.aborted) return;
      }
      await new Promise<void>((resolve) => {
        const done = () => {
          this.#wakeups.delete(done);
          signal?.removeEventListener("abort", done);
          resolve();
        };
        this.#wakeups.add(done);
        signal?.addEventListener("abort", done, { once: true });
      });
    }
  }

  async fetchByPiiId(piiId: string, opts?: StoreOptions) {
    const out = (this.#byPii.get(piiId) ?? []).filter((e) => visible(e, opts?.tenantId));
    if (out.length === 0) throw new SubjectNotFoundError();
    return out.map((e) => ({ ...e }));
  }

  async get(name: string) {
    return this.#checkpoints.get(name) ?? 0;
  }

  async save(name: string, lastId: number) {
    this.#checkpoints.set(name, lastId);
  }
}

export class MemoryKeyRing implements KeyRing, KeyRingLister {
  readonly #keys = new Map<string, Uint8Array>();
  async get(piiId: string) {
    return this.#keys.get(piiId) ?? null;
  }
  async put(piiId: string, key: Uint8Array) {
    this.#keys.set(piiId, key);
  }
  async forget(piiId: string) {
    this.#keys.delete(piiId);
  }
  async subjects() {
    return [...this.#keys.keys()];
  }
}

export class MemoryErasureLedger implements ErasureLedger {
  readonly #records: ShredRecord[] = [];
  #tail: Promise<unknown> = Promise.resolve();

  // Hashing is async, so serialize appends or two callers could chain off the same tail.
  append(piiId: string, erasedAt: Date, originGlobalId: number) {
    const run = this.#tail.then(async () => {
      const prevHash = this.#records.at(-1)?.hash ?? GENESIS_HASH;
      const hash = await shredRecordHash(prevHash, piiId, erasedAt, originGlobalId);
      this.#records.push({ piiId, erasedAt, originGlobalId, prevHash, hash });
    });
    this.#tail = run.catch(() => undefined);
    return run;
  }

  async entries() {
    await this.#tail;
    return this.#records.map((r) => ({ ...r }));
  }
}

/** Single-process stand-in: always acquires. */
export class MemoryAdvisoryLock implements AdvisoryLock {
  constructor(readonly name = "") {}
  async tryAcquire() {
    return true;
  }
  async release() {}
}
