import { rollingId } from '../budget/calculate.js';
import type { BudgetBalance } from '../budget/model.js';
import { hash } from '../core/identity.js';
import { burnCompare, hasWindowData } from '../windows/model.js';
import type { ChangeDecision, ChangeRequest, GateReason } from './model.js';

export function decide(
  request: ChangeRequest,
  budget: BudgetBalance,
  criticalEpisodes: string[],
  issuedAt: number,
): ChangeDecision {
  const objective = budget.objective;
  const short = budget.windows.find(window => window.id === rollingId(objective.gateShortMs))!;
  const reasons: GateReason[] = [...(budget.freeze?.reasons ?? [])];
  if (!hasWindowData(short, objective)) {
    reasons.push('gate-window-incomplete');
  } else if (burnCompare(short, objective, objective.gateMaxBurn) >= 0) {
    reasons.push('gate-burn-exceeded');
  }
  if (criticalEpisodes.length > 0) {
    reasons.push('critical-alert-open');
  }
  const draft: Omit<ChangeDecision, 'fingerprint'> = {
    request,
    issuedAt,
    result: reasons.length ? 'frozen' : 'approved',
    reasons,
    evidence: {
      budgetRevision: budget.revision,
      budgetFingerprint: budget.fingerprint,
      freezeFingerprint: budget.freeze?.fingerprint ?? null,
      basedOn: budget.basedOn,
      objectiveVersion: objective.version,
      exclusionRevision: budget.evidence.serviceExclusionRevision,
      asOf: budget.asOf,
      balance: budget.balance,
      short,
      criticalEpisodes,
    },
  };
  return { ...draft, fingerprint: hash('budgetbeacon/change-decision/v1', draft) };
}
