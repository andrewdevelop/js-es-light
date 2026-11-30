/**
 * Errors carry an HTTP-ish `status` so a Hono `app.onError` can map them
 * without a lookup table (see examples/hono).
 */
export class EsError extends Error {
  readonly status: number = 500;
  constructor(message: string, options?: { cause?: unknown }) {
    super(message, options);
    this.name = new.target.name;
  }
}

/** Another writer got to the aggregate first (optimistic concurrency). */
export class ConcurrencyConflictError extends EsError {
  override readonly status = 409;
  constructor(message = "event store concurrency conflict", options?: { cause?: unknown }) {
    super(message, options);
  }
}

export class AggregateNotFoundError extends EsError {
  override readonly status = 404;
  constructor(message = "aggregate not found", options?: { cause?: unknown }) {
    super(message, options);
  }
}

/** No events carry the given PiiID. */
export class SubjectNotFoundError extends EsError {
  override readonly status = 404;
  constructor(message = "es: no events found for the given PiiID") {
    super(message);
  }
}

export class PiiLookupUnsupportedError extends EsError {
  constructor(message = "es: underlying store does not implement PiiLookup") {
    super(message);
  }
}

/** The subject's key has been forgotten; declared PII fields are ciphertext forever. */
export class PiiUnrecoverableError extends EsError {
  override readonly status = 410;
  constructor(
    message = "es: pii: subject's key has been forgotten; declared PII fields are unrecoverable ciphertext",
  ) {
    super(message);
  }
}

export class NoErasureRecordError extends EsError {
  override readonly status = 404;
  constructor(message = "es: pii: no erasure record for the given PiiID") {
    super(message);
  }
}

export class NoKeyListerError extends EsError {
  constructor(
    message = "es: wrapped keyring: underlying KeyRing does not implement KeyRingLister",
  ) {
    super(message);
  }
}

/** Walk the `cause` chain — the JS counterpart of Go's `errors.Is`. */
export function isError<T extends Error>(err: unknown, ctor: new (...args: any[]) => T): err is T {
  let cur: unknown = err;
  for (let i = 0; i < 16 && cur instanceof Error; i++) {
    if (cur instanceof ctor) return true;
    cur = cur.cause;
  }
  return false;
}
