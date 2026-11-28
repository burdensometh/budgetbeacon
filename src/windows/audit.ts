import { missing } from '../core/errors.js';
import type { BudgetBalance } from '../budget/model.js';
import type { IngestIndex } from '../ingest/index.js';
import type { Exclusion } from '../policy/model.js';
import { ContributionContract } from './contract.js';
import type { ObservedContribution } from './contract.js';
import type { BurnWindow } from './model.js';
import { continuityReport } from './continuity.js';
import type { ContinuityReport } from './continuity.js';

export interface AuditedContribution {
  at: number;
  source: string;
  observationId: string;
  predecessorId: string | null;
  total: number;
  bad: number;
  state: 'measured' | 'anchor' | 'reset' | 'invalid' | 'gap';
  wrapped: boolean;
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

function activeSpan(row: Exclusion, source: string, at: number): boolean {
  return row.state === 'active' &&
    row.start <= at && at < row.end &&
    (row.sources === null || row.sources.includes(source));
}

function explain(entry: ObservedContribution, window: BurnWindow, exclusions: readonly Exclusion[],
  contract: ContributionContract): AuditedContribution {
  const { row, input } = entry;
  // The verdict comes from the shared contract; incident attribution is the
  // evidence for that verdict and is derived from the same active spans.
  const excluded = contract.isExcluded(row.source, row.at, window);
  const incidents = excluded
    ? exclusions.filter(scope => activeSpan(scope, row.source, row.at)).map(scope => scope.incidentId)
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
  const contract = ContributionContract.forBudget(
    ingest,
    budget.service,
    budget.objective.maxGapMs,
    budget.windows,
    budget.asOf,
    exclusions,
  );
  const result: AuditedContribution[] = [];
  let examined = 0;
  let next: number | null = null;
  const covered = contract.inWindow(window);
  for (const entry of contract.all()) {
    const { row } = entry;
    if (row.at < window.start || row.at >= window.end) {
      continue;
    }
    examined += 1;
    if (examined <= after) {
      continue;
    }
    if (result.length >= limit) {
      next ??= examined - 1;
      continue;
    }
    result.push(explain(entry, window, exclusions, contract));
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
