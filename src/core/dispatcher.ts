import type { DomainEvent } from "./event.js";

/**
 * - `projector`: builds a read model, needs strict ordering. Dispatch runs
 *   every projector for an event one at a time, in registration order. The
 *   first failure stops the projector chain (reactors are unaffected).
 * - `reactor`: a side effect (email, webhook). Started without being
 *   awaited; errors are only logged. Can be switched off while replaying
 *   history via `handleSideEffects(false)`.
 */
export type ListenerKind = "projector" | "reactor";

export type EventHandler = (event: DomainEvent, signal?: AbortSignal) => void | Promise<void>;

export interface EventListener {
  readonly kind: ListenerKind;
  handle: EventHandler;
}

export const projector = (handle: EventHandler): EventListener => ({ kind: "projector", handle });
export const reactor = (handle: EventHandler): EventListener => ({ kind: "reactor", handle });

/**
 * Resolves listeners for an event, in registration order. A pattern is an
 * exact event name, or ends in "*" for a prefix match ("user.*", or "*" for
 * everything).
 */
export interface ListenerProvider {
  registerListener(pattern: string, listener: EventListener): void;
  getListenersForEvent(event: DomainEvent): EventListener[];
}

export function patternMatches(pattern: string, name: string): boolean {
  if (pattern === name) return true;
  return pattern.endsWith("*") && name.startsWith(pattern.slice(0, -1));
}

export class InMemoryListenerProvider implements ListenerProvider {
  // One call-ordered list, not bucketed by pattern: result order must be
  // the order subscribe() was called in, whatever patterns are involved.
  readonly #registrations: { pattern: string; listener: EventListener }[] = [];

  registerListener(pattern: string, listener: EventListener): void {
    this.#registrations.push({ pattern, listener });
  }

  getListenersForEvent(event: DomainEvent): EventListener[] {
    return this.#registrations
      .filter((r) => patternMatches(r.pattern, event.name))
      .map((r) => r.listener);
  }
}

export interface EventDispatcher {
  subscribe(pattern: string, listener: EventListener): void;
  dispatch(event: DomainEvent, signal?: AbortSignal): Promise<void>;
  handleSideEffects(v: boolean): EventDispatcher;
}

export interface DispatcherOptions {
  provider?: ListenerProvider;
  /**
   * Called with each reactor's promise. On Cloudflare Workers pass
   * `(p) => c.executionCtx.waitUntil(p)` so reactors outlive the response.
   */
  waitUntil?: (promise: Promise<unknown>) => void;
  /** Reactor error sink (default: console.error). */
  onReactorError?: (err: unknown, event: DomainEvent) => void;
}

export class Dispatcher implements EventDispatcher {
  readonly #provider: ListenerProvider;
  readonly #waitUntil?: (p: Promise<unknown>) => void;
  readonly #onReactorError: (err: unknown, event: DomainEvent) => void;
  #withSideEffects = true;

  constructor(options: DispatcherOptions = {}) {
    this.#provider = options.provider ?? new InMemoryListenerProvider();
    this.#waitUntil = options.waitUntil;
    this.#onReactorError =
      options.onReactorError ??
      ((err, e) => console.error(`es: reactor error handling "${e.name}":`, err));
  }

  handleSideEffects(v: boolean): this {
    this.#withSideEffects = v;
    return this;
  }

  subscribe(pattern: string, listener: EventListener): void {
    this.#provider.registerListener(pattern, listener);
  }

  /** Runs projectors sequentially (first error is rethrown at the end), fires reactors detached. */
  async dispatch(event: DomainEvent, signal?: AbortSignal): Promise<void> {
    let projectorErr: { err: unknown } | undefined;

    for (const l of this.#provider.getListenersForEvent(event)) {
      if (l.kind === "reactor") {
        if (!this.#withSideEffects) continue;
        const p = Promise.resolve()
          .then(() => l.handle(event, signal))
          .catch((err) => this.#onReactorError(err, event));
        this.#waitUntil?.(p);
        continue;
      }

      if (projectorErr) continue; // an earlier projector already failed
      try {
        await l.handle(event, signal);
      } catch (err) {
        projectorErr = { err };
      }
    }

    if (projectorErr) throw projectorErr.err;
  }
}
