import { subjectExportToJSON } from "./dsar.js";
import { SubjectNotFoundError } from "./errors.js";
import type { DomainEvent } from "./event.js";
import type { StoreOptions } from "./store.js";

/** Optional capability of an EventStore: find every event for one data subject. */
export interface PiiLookup {
  /** Ascending by globalId. Throws SubjectNotFoundError when there are none. */
  fetchByPiiId(piiId: string, opts?: StoreOptions): Promise<DomainEvent[]>;
}

export interface AggregateHistory {
  tenantId: string;
  aggregateId: string;
  events: DomainEvent[];
}

export interface SubjectExport {
  piiId: string;
  aggregates: AggregateHistory[];
}

/** DSAR ("subject access request"): everything the store holds about one subject. */
export class SubjectExporter {
  constructor(private readonly lookup: PiiLookup) {}

  /** Events grouped per (tenant, aggregate), in first-seen order. */
  async export(piiId: string, opts?: StoreOptions): Promise<SubjectExport> {
    const events = await this.lookup.fetchByPiiId(piiId, opts);

    const result: SubjectExport = { piiId, aggregates: [] };
    const index = new Map<string, AggregateHistory>();
    for (const ev of events) {
      const key = `${ev.tenantId}/${ev.aggregateId}`;
      let h = index.get(key);
      if (!h) {
        h = { tenantId: ev.tenantId, aggregateId: ev.aggregateId, events: [] };
        index.set(key, h);
        result.aggregates.push(h);
      }
      h.events.push(ev);
    }
    return result;
  }

  /** Pretty-printed DSAR document (2-space indent, snake_case keys). */
  async exportJson(piiId: string, opts?: StoreOptions): Promise<string> {
    return JSON.stringify(subjectExportToJSON(await this.export(piiId, opts)), null, 2);
  }
}

export { SubjectNotFoundError };
