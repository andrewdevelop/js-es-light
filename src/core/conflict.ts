import { ConcurrencyConflictError } from "./errors.js";

/** Decides what happens after a ConcurrencyConflictError in `Repository.update`. */
export interface ConflictStrategy {
  /** Resolve to retry; throw to give up. `attempt` is 1-based. */
  onConflict(attempt: number, err: unknown, signal?: AbortSignal): Promise<void>;
}

export interface ConflictInfo {
  aggregateId: string;
  attempt: number;
  err: unknown;
}
export type ConflictHook = (info: ConflictInfo) => void;

/** Default: surface the first conflict to the caller. */
export function failOnConflict(): ConflictStrategy {
  return {
    async onConflict(_attempt, err) {
      throw err;
    },
  };
}

export interface RetryOptions {
  maxAttempts?: number; // default 5
  initialDelayMs?: number; // default 10
  maxDelayMs?: number; // default 500
  jitter?: boolean; // default true
}

/** Exponential backoff with jitter; gives up with a ConcurrencyConflictError after maxAttempts. */
export function retryOnConflict(options: RetryOptions = {}): ConflictStrategy {
  const max = Math.max(options.maxAttempts ?? 5, 1);
  const initial = options.initialDelayMs ?? 10;
  const maxDelay = options.maxDelayMs ?? 500;
  const jitter = options.jitter ?? true;

  return {
    async onConflict(attempt, err, signal) {
      if (attempt >= max) {
        throw new ConcurrencyConflictError(`giving up after ${attempt} attempts`, { cause: err });
      }
      let d = initial;
      for (let i = 1; i < attempt && d < maxDelay; i++) d *= 2;
      d = Math.min(d, maxDelay);
      if (jitter && d > 1) d = d / 2 + Math.random() * (d / 2);
      if (d <= 0) {
        signal?.throwIfAborted();
        return;
      }
      try {
        await sleep(d, signal);
      } catch (abort) {
        throw new ConcurrencyConflictError(
          `${err instanceof Error ? err.message : String(err)} (retry interrupted after ${attempt} attempts)`,
          { cause: abort },
        );
      }
    },
  };
}

export function sleep(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) return reject(signal.reason);
    const t = setTimeout(() => {
      signal?.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    const onAbort = () => {
      clearTimeout(t);
      reject(signal!.reason);
    };
    signal?.addEventListener("abort", onAbort, { once: true });
  });
}
