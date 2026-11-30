import type { EventListener } from "./dispatcher.js";
import type { DomainEvent } from "./event.js";

interface VersionWaiter {
  minVersion: number;
  resolve: () => void;
}

/**
 * Read-your-writes for an async read side: save the aggregate, then
 * `await notifier.waitFor(id, aggregate.version)` before responding.
 *
 * Keyed by (aggregate id, minimum aggregateVersion), not just the id:
 * if the projector already got there, `waitFor` resolves immediately; and
 * an unrelated concurrent write to the same aggregate can't wake a waiter
 * early. Wire it in with `notifierListener` (subscribed to "*" AFTER every
 * projector a waiter should be able to rely on), don't call `notify` by hand.
 */
export class EventNotifier {
  readonly #lastProjected = new Map<string, number>();
  readonly #waiters = new Map<string, VersionWaiter[]>();

  /** Resolves once an event for `aggId` with aggregateVersion >= minVersion was notified. */
  waitFor(aggId: string, minVersion: number, signal?: AbortSignal): Promise<void> {
    if ((this.#lastProjected.get(aggId) ?? 0) >= minVersion) return Promise.resolve();

    return new Promise<void>((resolve, reject) => {
      const waiter: VersionWaiter = {
        minVersion,
        resolve: () => {
          signal?.removeEventListener("abort", onAbort);
          resolve();
        },
      };
      const onAbort = () => {
        const list = this.#waiters.get(aggId)?.filter((w) => w !== waiter) ?? [];
        if (list.length) this.#waiters.set(aggId, list);
        else this.#waiters.delete(aggId);
        reject(signal!.reason);
      };
      if (signal?.aborted) return reject(signal.reason);
      signal?.addEventListener("abort", onAbort, { once: true });

      const list = this.#waiters.get(aggId) ?? [];
      list.push(waiter);
      this.#waiters.set(aggId, list);
    });
  }

  notify(event: DomainEvent): void {
    if (event.aggregateVersion > (this.#lastProjected.get(event.aggregateId) ?? 0)) {
      this.#lastProjected.set(event.aggregateId, event.aggregateVersion);
    }

    const pending = this.#waiters.get(event.aggregateId);
    if (!pending?.length) return;

    const remaining: VersionWaiter[] = [];
    for (const w of pending) {
      if (event.aggregateVersion >= w.minVersion) w.resolve();
      else remaining.push(w);
    }
    if (remaining.length) this.#waiters.set(event.aggregateId, remaining);
    else this.#waiters.delete(event.aggregateId);
  }
}

/** Adapts an EventNotifier into a projector-kind listener. */
export function notifierListener(notifier: EventNotifier): EventListener {
  return {
    kind: "projector",
    handle: (event) => notifier.notify(event),
  };
}
