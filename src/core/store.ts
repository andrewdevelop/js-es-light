import type { ConflictStrategy } from "./conflict.js";
import type { DomainEvent } from "./event.js";

export interface StoreOptions {
  /** Scope to one tenant: tenant-less ("global") events stay visible too. */
  tenantId?: string;
  /** Explicitly span every tenant (needed for Postgres RLS "strict" mode). */
  allTenants?: boolean;
  /** `Repository.update`: start from a fresh aggregate if none exists. */
  createIfMissing?: boolean;
  /** `Repository.update`: overrides the repository's strategy for this call. */
  conflictStrategy?: ConflictStrategy;
  /** Cancellation — the counterpart of Go's context.Context. */
  signal?: AbortSignal;
}

export interface EventStore {
  /**
   * Atomically append `events` (all for one aggregate) if the aggregate's
   * current version equals `expectedVersion`; otherwise throw
   * ConcurrencyConflictError. Assigns `globalId` (and `tenantId`) in place.
   */
  commit(events: DomainEvent[], expectedVersion: number, opts?: StoreOptions): Promise<void>;
  /** Throws AggregateNotFoundError when there are no events. */
  load(id: string, opts?: StoreOptions): Promise<DomainEvent[]>;
  /** Events with globalId > lastId, ascending, at most `limit` (0 = no limit). */
  fetchAfter(lastId: number, limit: number, opts?: StoreOptions): Promise<DomainEvent[]>;
  /**
   * Backfill from the beginning, then follow live. Ends when `opts.signal`
   * aborts or the consumer stops iterating; a backend failure is thrown
   * from the iterator.
   */
  streamAll(opts?: StoreOptions): AsyncIterable<DomainEvent>;
}

export function mergeOptions(opts: StoreOptions | undefined, over: StoreOptions): StoreOptions {
  return { ...opts, ...over };
}
