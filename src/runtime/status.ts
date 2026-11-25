import type { AlertStatus } from '../alerts/model.js';
import type { BalanceSummary } from '../budget/ledger.js';
import type { BudgetBalance } from '../budget/model.js';
import { serviceSources } from '../ingest/activity.js';
import type { ServiceSourceStatus } from '../ingest/activity.js';
import type { ServiceObjective } from '../policy/model.js';
import type { Projection } from './projection.js';

export type BudgetStaleness = 'unpublished' | 'clock-advanced' | 'contract' | 'observations' | 'exclusions' | 'sources';

export interface ServiceStatus {
  service: string;
  asOf: number;
  objective: ServiceObjective;
  observationCount: number;
  sources: ServiceSourceStatus[];
  budget: BalanceSummary | null;
  staleBecause: BudgetStaleness[];
  openAlerts: Pick<AlertStatus, 'ruleId' | 'episodeId'>[];
  pendingNotices: number;
}

export function changesSinceBudget(
  state: Projection,
  budget: BudgetBalance,
  contract: ServiceObjective,
  asOf: number,
): BudgetStaleness[] {
  const causes: BudgetStaleness[] = [];
  if (budget.asOf !== asOf) {
    causes.push('clock-advanced');
  }
  if (budget.evidence.objectiveVersion !== contract.version) {
    causes.push('contract');
  }
  if (budget.evidence.serviceObservationRevision !== state.ingest.serviceRevision(budget.service)) {
    causes.push('observations');
  }
  if (budget.evidence.serviceExclusionRevision !== state.policy.exclusionRevision(budget.service)) {
    causes.push('exclusions');
  }
  if (budget.evidence.sourceRevision !== state.sourceRevision) {
    causes.push('sources');
  }
  return causes;
}

export function describeService(state: Projection, service: string, asOf: number): ServiceStatus {
  const objective = state.policy.objectiveAt(service, asOf);
  const budget = state.budgets.latest(service);
  const summaries = budget ? state.budgets.history(service, budget.revision - 1, 1) : [];
  const staleBecause = budget ? changesSinceBudget(state, budget, objective, asOf) : ['unpublished' as const];
  const openAlerts = state.alerts.status(service)
    .filter(row => row.episodeId !== null)
    .map(row => ({ ruleId: row.ruleId, episodeId: row.episodeId }));
  return {
    service,
    asOf,
    objective,
    observationCount: state.ingest.count(service),
    sources: serviceSources(state.ingest, objective, asOf),
    budget: summaries[0] ?? null,
    staleBecause,
    openAlerts,
    pendingNotices: state.alerts.outbox(service).length,
  };
}
