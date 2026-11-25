import { missing } from '../core/errors.js';
import type { BudgetBalance } from '../budget/model.js';
import type { IngestIndex } from '../ingest/index.js';
import { ExclusionIndex } from '../policy/intervals.js';
import type { Exclusion } from '../policy/model.js';
import type { RecordedObservation } from '../ingest/model.js';
import { contributions } from './contributions.js';
import type { Contribution } from './contributions.js';
import type { BurnWindow } from './model.js';
import { continuityReport } from './continuity.js';
import type { ContinuityReport } from './continuity.js';

export interface AuditedContribution extends Contribution {
  receivedAt: number;
  routeEffectiveAt: number;
  excluded: boolean;
  incidents: string[];
}

export interface WindowAudit {
  budgetFingerprint: string;
  window: BurnWindow;
  examined: number;
  rows: AuditedContribution[];
  next: number | null;
  continuity: ContinuityReport;
}

function containsSpan(row: Exclusion, source: string, at: number): boolean {
  return row.state === 'active' &&
    row.start <= at && at < row.end &&
    (row.sources === null || row.sources.includes(source));
}

function explain(
  row: Contribution,
  input: RecordedObservation,
  index: ExclusionIndex,
  exclusions: readonly Exclusion[],
): AuditedContribution {
  const excluded = index.excludes(row.source, row.at);
  const incidents = excluded
    ? exclusions.filter(entry => containsSpan(entry, row.source, row.at)).map(entry => entry.incidentId)
    : [];
  return {
    ...row,
    receivedAt: input.receivedAt,
    routeEffectiveAt: input.route.effectiveAt,
    excluded,
    incidents,
  };
}

/** Uses the ingest and policy projection at budget.basedOn, not the live state. */
export function auditWindow(
  budget: BudgetBalance,
  ingest: IngestIndex,
  exclusions: readonly Exclusion[],
  windowId: string,
  after: number,
  limit: number,
): WindowAudit {
  const window = budget.windows.find(row => row.id === windowId);
  if (!window) {
    missing('budget does not contain the selected window');
  }
  // Reconstruct from the same earliest bound used in multi-window evaluation.
  const start = Math.min(...budget.windows.map(row => row.start));
  const input = ingest.slice(budget.service, start, budget.asOf);
  const index = new ExclusionIndex(exclusions, window);
  const result: AuditedContribution[] = [];
  let examined = 0;
  let next: number | null = null;
  const rows = contributions(input, budget.objective.maxGapMs);
  const covered: (Contribution & { excluded: boolean })[] = [];
  for (let offset = 0; offset < rows.length; offset += 1) {
    const row = rows[offset]!;
    if (row.at < window.start || row.at >= window.end) {
      continue;
    }
    covered.push({ ...row, excluded: index.excludes(row.source, row.at) });
    examined += 1;
    if (examined <= after) {
      continue;
    }
    if (result.length >= limit) {
      next ??= examined - 1;
      continue;
    }
    result.push(explain(row, input.rows[offset]!, index, exclusions));
  }
  return {
    budgetFingerprint: budget.fingerprint,
    window,
    examined,
    rows: result,
    next,
    continuity: continuityReport(covered, window, budget.objective.maxGapMs),
  };
}
