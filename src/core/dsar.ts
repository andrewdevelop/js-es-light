import type { SubjectExport } from "./pii-lookup.js";

/** The stable, snake_case JSON shape handed to a data subject. */
export function subjectExportToJSON(x: SubjectExport, generatedAt: Date = new Date()) {
  return {
    pii_id: x.piiId,
    generated_at: generatedAt.toISOString(),
    aggregates: x.aggregates.map((agg) => ({
      tenant_id: agg.tenantId,
      aggregate_id: agg.aggregateId,
      events: agg.events.map((ev) => ({
        id: ev.id,
        name: ev.name,
        version: ev.version,
        aggregate_version: ev.aggregateVersion,
        occurred_at: ev.occurredAt.toISOString(),
        ...(ev.actorId ? { actor: { id: ev.actorId, type: ev.actorType ?? "" } } : {}),
        ...(ev.metadata && Object.keys(ev.metadata).length ? { metadata: ev.metadata } : {}),
        pii_unrecoverable: ev.piiUnrecoverable,
        payload: ev.payload,
      })),
    })),
  };
}
