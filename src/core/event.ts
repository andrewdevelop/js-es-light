import { PiiUnrecoverableError } from "./errors.js";

/** Nil UUID — events with no tenant, visible to every tenant. */
export const GLOBAL_TENANT_ID = "00000000-0000-0000-0000-000000000000";

export type JsonValue =
  | string
  | number
  | boolean
  | null
  | JsonValue[]
  | { [key: string]: JsonValue };
export type JsonObject = { [key: string]: JsonValue };

/** What an aggregate sees in `apply`, and what gets recorded: a name + a JSON payload. */
export interface Event<N extends string = string, P = unknown> {
  name: N;
  payload: P;
}

/**
 * Envelope for metadata and payload of an event.
 *
 * Optional fields use `null` for "not set" (never `undefined`), so a JSON
 * consumer always sees every key. `globalId` is 0 until the store assigns it.
 */
export interface DomainEvent {
  globalId: number;
  id: string;
  tenantId: string;
  aggregateId: string;
  aggregateVersion: number;
  /** Payload schema version. */
  version: number;
  name: string;
  payload: any;
  metadata: Record<string, unknown> | null;
  actorId: string | null;
  actorType: string | null;
  piiId: string | null;
  /** Field manifest PiiAnonymizer.seal writes: which payload fields were encrypted. */
  piiFields: { payload: string[] } | null;
  /** Not a stored column: set in memory by PiiAnonymizer.open when the key was forgotten. */
  piiUnrecoverable: boolean;
  occurredAt: Date;
}

export interface Checkpointer {
  get(name: string, opts?: { signal?: AbortSignal }): Promise<number>;
  save(name: string, lastId: number, opts?: { signal?: AbortSignal }): Promise<void>;
}

export interface AdvisoryLock {
  /** Non-blocking; true if this caller now holds the lock. */
  tryAcquire(signal?: AbortSignal): Promise<boolean>;
  release(signal?: AbortSignal): Promise<void>;
}

export function checkPiiOpen(e: DomainEvent): void {
  if (e.piiUnrecoverable) throw new PiiUnrecoverableError();
}
