import { fields, choice, id, object, string } from '../core/validation.js';
import type { BudgetArithmetic } from '../budget/model.js';
import type { BurnWindow } from '../windows/model.js';

export interface ChangeRequest {
  id: string;
  service: string;
  actor: string;
  kind: 'routine' | 'emergency';
  description: string;
}

export type GateReason =
  | 'budget-exhausted'
  | 'budget-evidence-incomplete'
  | 'gate-window-incomplete'
  | 'gate-burn-exceeded'
  | 'critical-alert-open';

export interface GateEvidence {
  budgetRevision: number;
  budgetFingerprint: string;
  freezeFingerprint: string | null;
  basedOn: number;
  objectiveVersion: number;
  exclusionRevision: number;
  asOf: number;
  balance: BudgetArithmetic;
  short: BurnWindow;
  criticalEpisodes: string[];
}

export interface ChangeDecision {
  request: ChangeRequest;
  result: 'approved' | 'frozen';
  issuedAt: number;
  reasons: GateReason[];
  evidence: GateEvidence;
  fingerprint: string;
}

export function changeRequest(input: unknown): ChangeRequest {
  const data = object(input);
  fields(data, ['id', 'service', 'actor', 'kind', 'description']);
  return {
    id: id(data.id, 'change.id'),
    service: id(data.service, 'change.service'),
    actor: id(data.actor, 'change.actor'),
    kind: choice(data.kind, 'change.kind', ['routine', 'emergency']),
    description: string(data.description, 'change.description', 1_000),
  };
}
