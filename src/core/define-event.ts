import type { Event } from "./event.js";

/** Store-level behaviour of an event, declared once next to its payload type. */
export interface EventSpec<P = unknown> {
  /** Payload fields to encrypt with the event's piiId key (crypto-shredding). */
  pii?: readonly (keyof P & string)[];
  /** Committing this event forgets its piiId's key ("right to be forgotten"). */
  requestsErasure?: boolean;
  /** Validate / upcast the stored payload during replay (e.g. `schema.parse`). */
  decode?: (payload: unknown, schemaVersion: number) => P;
}

/** A first-class event type: runtime name + metadata, with the payload type attached. */
export interface EventDef<N extends string = string, P = unknown> extends EventSpec<P> {
  readonly name: N;
  /** Type-level only; never set at runtime. */
  readonly __payload?: P;
}

export type PayloadOf<D> = D extends EventDef<string, infer P> ? P : never;
/** `{ name, payload }` union member for a definition — what `apply` receives. */
export type EventOf<D extends EventDef<any, any>> =
  D extends EventDef<infer N, infer P> ? Event<N, P> : never;

/**
 * ```ts
 * const UserRegistered = defineEvent<{ email: string; name: string }>()("user.registered", { pii: ["email"] });
 * ```
 * (Curried because TypeScript can't infer the name while you spell out the payload type.)
 */
export function defineEvent<P = Record<string, never>>() {
  return <const N extends string>(name: N, spec: EventSpec<P> = {}): EventDef<N, P> => ({
    name,
    ...spec,
  });
}

export type EventIndex = ReadonlyMap<string, EventDef>;

export function indexEvents(defs: readonly EventDef<any, any>[]): EventIndex {
  const map = new Map<string, EventDef>();
  for (const d of defs) {
    if (map.has(d.name)) throw new Error(`es: event "${d.name}" defined twice`);
    map.set(d.name, d);
  }
  return map;
}
