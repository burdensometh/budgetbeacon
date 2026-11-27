import type { AlertNotice } from '../alerts/model.js';
import type { BudgetBalance } from '../budget/model.js';
import type { ChangeDecision } from '../changegate/model.js';
import { missing } from '../core/errors.js';
import type { RecordedObservation } from '../ingest/model.js';
import type { Frame } from './format.js';
import { inspect } from './store.js';
import { Projection } from '../runtime/projection.js';

interface ObservationMatch {
  service: string;
  source: string;
  generation: string;
  points: number;
  earliestAt: number;
  latestAt: number;
  highestSequence: number;
}

function summarizeReadings(rows: readonly RecordedObservation[]): ObservationMatch[] {
  const streams = new Map<string, ObservationMatch>();
  for (const { route, observation } of rows) {
    const stream = JSON.stringify([route.service, route.source, observation.generation]);
    const item = streams.get(stream) ?? {
      service: route.service,
      source: route.source,
      generation: observation.generation,
      points: 0,
      earliestAt: observation.at,
      latestAt: observation.at,
      highestSequence: observation.sequence,
    };
    item.points += 1;
    item.earliestAt = Math.min(item.earliestAt, observation.at);
    item.latestAt = Math.max(item.latestAt, observation.at);
    item.highestSequence = Math.max(item.highestSequence, observation.sequence);
    streams.set(stream, item);
  }
  return Array.from(streams.values());
}

function balanceLinks(budget: BudgetBalance) {
  const { evidence } = budget;
  return {
    service: budget.service,
    fingerprint: budget.fingerprint,
    revision: budget.revision,
    priorFingerprint: budget.previous,
    objectiveVersion: evidence.objectiveVersion,
    sourceEntry: evidence.sourceRevision || null,
    observationEntry: evidence.serviceObservationRevision || null,
    exclusionEntry: evidence.serviceExclusionRevision || null,
    recalculationPrefix: budget.basedOn,
    freezeFingerprint: budget.freeze?.fingerprint ?? null,
  };
}

function gateLinks(decision: ChangeDecision) {
  return {
    service: decision.request.service,
    changeId: decision.request.id,
    fingerprint: decision.fingerprint,
    decision: decision.result,
    budgetFingerprint: decision.evidence.budgetFingerprint,
    budgetRevision: decision.evidence.budgetRevision,
    freezeFingerprint: decision.evidence.freezeFingerprint,
    episodeIds: decision.evidence.criticalEpisodes,
  };
}

function noticeLinks(notice: AlertNotice) {
  return {
    service: notice.evidence.service,
    episodeId: notice.episodeId,
    transition: notice.transition,
    budgetFingerprint: notice.evidence.budgetFingerprint,
  };
}

function describe(frame: Frame, state: Projection) {
  const { seq, at, digest, previous, event } = frame;
  const header = { seq, at, digest, previous, kind: event.kind };
  switch (event.kind) {
    case 'observation.recorded':
      return { ...header, points: event.data.length, streams: summarizeReadings(event.data) };
    case 'probe.corrected':
      return {
        ...header,
        correction: {
          service: event.data.service,
          source: event.data.source,
          generation: event.data.generation,
          sequence: event.data.sequence,
          at: event.data.at,
          previousOutcome: event.data.previousOutcome,
          outcome: event.data.outcome,
        },
      };
    case 'budget.published':
      return { ...header, links: balanceLinks(event.data) };
    case 'change.issued':
      return { ...header, links: gateLinks(event.data) };
    case 'delivery.attempted':
      return {
        ...header,
        delivery: event.data,
        links: noticeLinks(state.alerts.notice(event.data.noticeId).notice),
      };
    case 'source.routed':
      return { ...header, route: event.data };
    case 'objective.published':
      return { ...header, contract: event.data };
    case 'incident.confirmed':
      return { ...header, incident: event.data };
    case 'exclusion.revised':
      return { ...header, exclusion: event.data };
  }
}

export async function traceDetail(path: string, through: number) {
  const state = new Projection();
  let detail: ReturnType<typeof describe> | undefined;
  await inspect(path, frame => {
    state.apply(frame);
    if (frame.seq === through) {
      detail = describe(frame, state);
    }
  }, through);
  if (!detail) {
    missing('requested journal entry does not exist');
  }
  return detail;
}
