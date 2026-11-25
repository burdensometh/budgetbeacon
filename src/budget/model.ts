import { hash } from '../core/identity.js';
import type { BudgetPeriod } from '../policy/calendar.js';
import type { ServiceObjective } from '../policy/model.js';
import type { BurnWindow } from '../windows/model.js';

export interface BudgetArithmetic {
  allowedPpm: number;
  earnedMicros: string;
  spentMicros: string;
  remainingMicros: string;
  remainingFraction: number | null;
}

export interface CalculationEvidence {
  serviceObservationRevision: number;
  serviceExclusionRevision: number;
  objectiveVersion: number;
  sourceRevision: number;
  inputRows: number;
}

export interface FreezeRecord {
  reasons: ('budget-exhausted' | 'budget-evidence-incomplete')[];
  fingerprint: string;
}

export interface BudgetBalance {
  service: string;
  revision: number;
  asOf: number;
  publishedAt: number;
  basedOn: number;
  previous: string | null;
  objective: ServiceObjective;
  period: BudgetPeriod;
  balance: BudgetArithmetic;
  windows: BurnWindow[];
  evidence: CalculationEvidence;
  freeze: FreezeRecord | null;
  fingerprint: string;
}

export type BudgetDraft = Omit<BudgetBalance, 'fingerprint' | 'freeze'>;

export function sealBudget(draft: BudgetDraft, reasons: FreezeRecord['reasons']): BudgetBalance {
  const freeze = reasons.length === 0 ? null : {
    reasons,
    fingerprint: hash('budgetbeacon/freeze/v1', {
      service: draft.service,
      asOf: draft.asOf,
      objective: draft.objective.version,
      evidence: draft.evidence,
      balance: draft.balance,
      reasons,
    }),
  };
  const record = { ...draft, freeze };
  return { ...record, fingerprint: hash('budgetbeacon/budget/v1', record) };
}
