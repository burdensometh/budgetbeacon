import type { DeliveryAttempt } from '../alerts/model.js';
import type { BudgetBalance } from '../budget/model.js';
import type { ChangeDecision } from '../changegate/model.js';
import { changeRequest } from '../changegate/model.js';
import { invalid } from '../core/errors.js';
import { timestamp } from '../core/time.js';
import { choice, fields, id, integer, object, string } from '../core/validation.js';
import type { RecordedObservation, ProbeCorrection, SourceRoute } from '../ingest/model.js';
import { probeCorrection, recordedBatch, sourceRoute } from '../ingest/model.js';
import type { Exclusion, Incident, ServiceObjective } from '../policy/model.js';
import { exclusion, incident, objective } from '../policy/model.js';

export type JournalEvent =
  | { kind: 'source.routed'; data: SourceRoute }
  | { kind: 'observation.recorded'; data: RecordedObservation[] }
  | { kind: 'probe.corrected'; data: ProbeCorrection }
  | { kind: 'objective.published'; data: ServiceObjective }
  | { kind: 'incident.confirmed'; data: Incident }
  | { kind: 'exclusion.revised'; data: Exclusion }
  | { kind: 'budget.published'; data: BudgetBalance }
  | { kind: 'delivery.attempted'; data: DeliveryAttempt }
  | { kind: 'change.issued'; data: ChangeDecision };

const kinds = [
  'source.routed',
  'observation.recorded',
  'probe.corrected',
  'objective.published',
  'incident.confirmed',
  'exclusion.revised',
  'budget.published',
  'delivery.attempted',
  'change.issued',
] as const;

export function digest(value: unknown, label: string): string {
  const result = string(value, label, 64);
  if (!/^[\da-f]{64}$/.test(result)) {
    invalid(label + ' must be a SHA-256 hex digest');
  }
  return result;
}

function delivery(input: unknown): DeliveryAttempt {
  const data = object(input);
  fields(data, ['noticeId', 'attempt', 'attemptedAt', 'result', 'status', 'detail', 'nextAt']);
  const result = choice(data.result, 'delivery.result', ['delivered', 'retry']);
  const status = data.status === null ? null : integer(data.status, 'delivery.status', 100, 599);
  const attemptedAt = timestamp(data.attemptedAt, 'delivery.attemptedAt');
  const nextAt = data.nextAt === null ? null : timestamp(data.nextAt, 'delivery.nextAt');
  const ok = status !== null && status >= 200 && status < 300;
  if ((result === 'delivered') !== ok || (ok ? nextAt !== null : nextAt === null || nextAt <= attemptedAt)) {
    invalid('delivery outcome and retry schedule are inconsistent');
  }
  return {
    noticeId: digest(data.noticeId, 'delivery.noticeId'),
    attempt: integer(data.attempt, 'delivery.attempt', 1),
    attemptedAt,
    result,
    status,
    detail: data.detail === null ? null : string(data.detail, 'delivery.detail', 500),
    nextAt,
  };
}

export function journalEvent(input: unknown): JournalEvent {
  const data = object(input);
  fields(data, ['kind', 'data']);
  const kind = choice(data.kind, 'event.kind', kinds);
  switch (kind) {
    case 'source.routed':
      return { kind, data: sourceRoute(data.data) };
    case 'observation.recorded': {
      const batch = recordedBatch(data.data);
      if (batch.length === 0) {
        invalid('journal observation batch is empty');
      }
      return { kind, data: batch };
    }
    case 'probe.corrected':
      return { kind, data: probeCorrection(data.data) };
    case 'objective.published':
      return { kind, data: objective(data.data) };
    case 'incident.confirmed':
      return { kind, data: incident(data.data) };
    case 'exclusion.revised':
      return { kind, data: exclusion(data.data) };
    case 'budget.published': {
      // Projection validates the full record against the calculation at the frame prefix.
      const body = object(data.data);
      id(body.service, 'budget.service');
      timestamp(body.asOf, 'budget.asOf');
      digest(body.fingerprint, 'budget.fingerprint');
      return { kind, data: body as unknown as BudgetBalance };
    }
    case 'change.issued': {
      const body = object(data.data);
      changeRequest(body.request);
      digest(body.fingerprint, 'change.fingerprint');
      return { kind, data: body as unknown as ChangeDecision };
    }
    case 'delivery.attempted':
      return { kind, data: delivery(data.data) };
  }
}
