import type { EventDef, EventIndex } from "./define-event.js";
import { type DomainEvent, type Event, GLOBAL_TENANT_ID } from "./event.js";

/** Optional knobs for `recordThat`. AggregateID/AggregateVersion/Name are always derived. */
export interface RecordOptions {
  /** Payload schema version (default 1). */
  eventVersion?: number;
  /** The time came from an external system (default: now). */
  occurredAt?: Date;
  /** Re-importing — keep the original ID. */
  eventId?: string;
  actor?: { id: string; type: string };
  /** Subject whose key encrypts the event's declared PII fields. */
  piiId?: string;
  /** Merged into the envelope metadata. */
  metadata?: Record<string, unknown>;
}

/** What `Repository` needs from an aggregate. */
export interface Reconstitutable {
  id: string;
  version: number;
  apply(event: Event): void;
  getUncommittedEvents(): DomainEvent[];
  clearEvents(): void;
}

/**
 * Extend, implement `apply` (a pure state mutation — no validation), and
 * call `recordThat` from command methods after checking invariants.
 *
 * ```ts
 * const Registered = defineEvent<{ email: string }>()("user.registered", { pii: ["email"] });
 * const EmailChanged = defineEvent<{ email: string }>()("user.email_changed", { pii: ["email"] });
 *
 * class User extends BaseAggregate<EventOf<typeof Registered | typeof EmailChanged>> {
 *   static events = [Registered, EmailChanged];
 *   email = "";
 *   apply(e: ...) { this.email = e.payload.email; }
 *   register(email: string) { this.recordThat(Registered, { email }); }
 * }
 * ```
 */
export abstract class BaseAggregate<E extends Event = Event> implements Reconstitutable {
  id: string = GLOBAL_TENANT_ID;
  version = 0;
  #uncommitted: DomainEvent[] = [];

  abstract apply(event: E): void;

  getUncommittedEvents(): DomainEvent[] {
    return this.#uncommitted;
  }

  clearEvents(): void {
    this.#uncommitted = [];
  }

  recordThat<N extends E["name"]>(
    def: EventDef<N, Extract<E, { name: N }>["payload"]>,
    payload: Extract<E, { name: N }>["payload"],
    opts: RecordOptions = {},
  ): void {
    const name = def.name;
    this.version++;
    try {
      this.apply({ name, payload } as unknown as E);
    } catch (err) {
      this.version--;
      throw err;
    }

    let serialized: unknown;
    try {
      serialized = JSON.parse(JSON.stringify(payload ?? null));
    } catch (err) {
      this.version--;
      throw new Error(`es: marshal payload for "${name}"`, { cause: err });
    }

    const e: DomainEvent = {
      globalId: 0,
      id: opts.eventId ?? crypto.randomUUID(),
      tenantId: GLOBAL_TENANT_ID,
      aggregateId: this.id,
      aggregateVersion: this.version,
      version: opts.eventVersion ?? 1,
      name,
      payload: serialized,
      metadata: opts.metadata ? { ...opts.metadata } : null,
      actorId: opts.actor?.id ?? null,
      actorType: opts.actor?.type ?? null,
      piiId: opts.piiId ?? null,
      piiFields: null,
      piiUnrecoverable: false,
      occurredAt: opts.occurredAt ?? new Date(),
    };
    this.#uncommitted.push(e);
  }
}

/** Replays stored events onto a fresh aggregate. Unknown event names are an error. */
export function loadFromHistory(
  ar: Reconstitutable,
  events: DomainEvent[],
  index: EventIndex,
): void {
  for (const e of events) {
    const spec = index.get(e.name);
    if (!spec) throw new Error(`es: no event registered for "${e.name}"`);

    let payload = e.payload;
    if (spec.decode) {
      try {
        payload = spec.decode(payload, e.version);
      } catch (err) {
        throw new Error(`es: decode payload for "${e.name}"`, { cause: err });
      }
    }
    try {
      ar.apply({ name: e.name, payload });
    } catch (err) {
      throw new Error(`es: replay "${e.name}"`, { cause: err });
    }
    ar.version = e.aggregateVersion;
  }
}
