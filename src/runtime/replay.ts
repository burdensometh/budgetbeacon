import { missing } from '../core/errors.js';
import type { IndexedDecision } from '../changegate/ledger.js';
import type { BudgetBalance } from '../budget/model.js';
import type { Frame } from '../journal/format.js';
import { inspectFrames } from '../journal/store.js';
import type { ReadReport } from '../journal/store.js';
import { Projection } from './projection.js';
import { replayWithCache } from './replay-cache.js';

export interface TraceRow {
  seq: number;
  at: number;
  kind: Frame['event']['kind'];
  digest: string;
}

export interface ReplaySelection {
  through?: number;
  service?: string;
  limit: number;
  after: number;
}

export interface Replay {
  journal: ReadReport;
  projection: Projection;
  trace: TraceRow[];
  cache?: {
    hit: boolean;
    base: number;
    framesParsed: number;
  };
}

function matches(frame: Frame, service: string): boolean {
  const { event } = frame;
  switch (event.kind) {
    case 'source.routed':
    case 'objective.published':
    case 'incident.confirmed':
    case 'exclusion.revised':
    case 'budget.published':
      return event.data.service === service;
    case 'observation.recorded':
      return event.data.some(row => row.route.service === service);
    case 'change.issued':
      return event.data.request.service === service;
    case 'delivery.attempted':
      return false;
  }
}

/** A whole-journal projection with no trace window can be served from the bounded prefix cache. */
function cacheable(selection: ReplaySelection): boolean {
  return selection.service === undefined && selection.limit === 0;
}

export async function replay(path: string, selection: ReplaySelection): Promise<Replay> {
  const through = selection.through ?? Number.MAX_SAFE_INTEGER;
  if (cacheable(selection)) {
    const result = await replayWithCache(path, through);
    if (selection.through !== undefined && result.journal.head.seq !== selection.through) {
      missing('requested journal entry does not exist');
    }
    return { journal: result.journal, projection: result.projection, trace: [], cache: result.cache };
  }

  const projection = new Projection();
  const trace: TraceRow[] = [];
  const journal: ReadReport = await inspectFrames(path, frame => {
    projection.apply(frame);
    const serviceMatches = selection.service === undefined || (
      frame.event.kind === 'delivery.attempted'
        ? projection.alerts.notice(frame.event.data.noticeId).notice.evidence.service === selection.service
        : matches(frame, selection.service)
    );
    if (trace.length < selection.limit && frame.seq > selection.after && serviceMatches) {
      trace.push({ seq: frame.seq, at: frame.at, kind: frame.event.kind, digest: frame.digest });
    }
  }, through);
  if (selection.through !== undefined && journal.head.seq !== selection.through) {
    missing('requested journal entry does not exist');
  }
  return { journal, projection, trace };
}

export async function replayDecision(
  path: string,
  reference: IndexedDecision,
): Promise<{ journal: Replay['journal']; decision: IndexedDecision; budget: BudgetBalance }> {
  const { journal, projection } = await replay(path, { through: reference.entry, after: 0, limit: 0 });
  const decision = projection.gate.get(reference.decision.request.id);
  const budget = projection.budgets.fingerprint(decision.decision.evidence.budgetFingerprint);
  return { journal, decision, budget };
}
