import { loadFromHistory, type Reconstitutable } from "./aggregate.js";
import { type ConflictHook, type ConflictStrategy, failOnConflict } from "./conflict.js";
import { type EventDef, type EventIndex, indexEvents } from "./define-event.js";
import { AggregateNotFoundError, ConcurrencyConflictError, isError } from "./errors.js";
import type { EventStore, StoreOptions } from "./store.js";

export interface RepositoryOptions {
  /** Default conflict strategy for `update` (default: fail on first conflict). */
  conflictStrategy?: ConflictStrategy;
  /** Called on every conflict, before the strategy decides — metrics/logging. */
  onConflict?: ConflictHook;
}

/** An aggregate class: constructible with no arguments, declaring the events it can replay. */
export interface AggregateClass<T extends Reconstitutable> {
  new (): T;
  readonly events: readonly EventDef<any, any>[];
}

/**
 * ```ts
 * const users = new Repository(store, User);
 * await users.update(id, (u) => u.changeEmail("x@y.io"));
 * ```
 */
export class Repository<T extends Reconstitutable> {
  readonly #strategy: ConflictStrategy;
  readonly #onConflict?: ConflictHook;
  readonly #events: EventIndex;

  constructor(
    private readonly store: EventStore,
    private readonly aggregate: AggregateClass<T>,
    options: RepositoryOptions = {},
  ) {
    this.#events = indexEvents(aggregate.events);
    this.#strategy = options.conflictStrategy ?? failOnConflict();
    this.#onConflict = options.onConflict;
  }

  /** Rebuild an aggregate from its history. Throws AggregateNotFoundError. */
  async load(id: string, opts?: StoreOptions): Promise<T> {
    const events = await this.store.load(id, opts);
    if (events.length === 0) throw new AggregateNotFoundError();

    const agg = new this.aggregate();
    agg.id = id;
    loadFromHistory(agg, events, this.#events);
    return agg;
  }

  /** Persist uncommitted events with optimistic concurrency. */
  async save(agg: T, opts?: StoreOptions): Promise<void> {
    const events = agg.getUncommittedEvents();
    if (events.length === 0) return;

    const expectedVersion = agg.version - events.length;
    await this.store.commit(events, expectedVersion, opts);
    agg.clearEvents();
  }

  /**
   * load → fn → save, re-running the whole cycle on a ConcurrencyConflictError
   * according to the conflict strategy (the repo's, or `opts.conflictStrategy`).
   * `fn` may therefore run more than once — keep it free of side effects
   * beyond the aggregate itself.
   */
  async update(
    id: string,
    fn: (agg: T) => void | Promise<void>,
    opts?: StoreOptions,
  ): Promise<void> {
    const strategy = opts?.conflictStrategy ?? this.#strategy;

    for (let attempt = 1; ; attempt++) {
      opts?.signal?.throwIfAborted();

      let agg: T;
      try {
        agg = await this.load(id, opts);
      } catch (err) {
        if (!(isError(err, AggregateNotFoundError) && opts?.createIfMissing)) throw err;
        agg = new this.aggregate();
        agg.id = id;
      }

      await fn(agg);

      try {
        await this.save(agg, opts);
        return;
      } catch (err) {
        if (!isError(err, ConcurrencyConflictError)) throw err;
        this.#onConflict?.({ aggregateId: id, attempt, err });
        await strategy.onConflict(attempt, err, opts?.signal);
      }
    }
  }
}
