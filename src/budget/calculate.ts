import type { IngestIndex } from '../ingest/index.js';
import { periodFor } from '../policy/calendar.js';
import type { Interval } from '../policy/calendar.js';
import type { PolicyIndex } from '../policy/index.js';
import type { ServiceObjective } from '../policy/model.js';
import { allowedPpm, PPM } from '../policy/model.js';
import { evaluateWindows } from '../windows/engine.js';
import { decimal, hasWindowData, ratio } from '../windows/model.js';
import type { WindowSpec } from '../windows/model.js';
import { sealBudget } from './model.js';
import type { BudgetBalance, FreezeRecord } from './model.js';

export interface Calculation {
  service: string;
  asOf: number;
  publishedAt: number;
  basedOn: number;
  sourceRevision: number;
  previous: BudgetBalance | undefined;
}

export function rollingId(duration: number): string {
  return 'rolling:' + duration;
}

/** Budget accounting window plus one rolling window per distinct gate/rule span. */
export function windowSpecs(objective: ServiceObjective, asOf: number, period: Interval): WindowSpec[] {
  const lengths = new Set<number>([objective.gateShortMs]);
  for (const rule of objective.rules) {
    lengths.add(rule.shortMs);
    lengths.add(rule.longMs);
  }
  const specs: WindowSpec[] = [{
    id: 'budget',
    start: Math.max(period.start, objective.effectiveAt),
    end: asOf,
  }];
  for (const length of Array.from(lengths).sort((a, b) => a - b)) {
    specs.push({ id: rollingId(length), start: Math.max(0, asOf - length), end: asOf });
  }
  return specs;
}

export function calculateBudget(
  ingest: IngestIndex,
  policy: PolicyIndex,
  request: Calculation,
): BudgetBalance {
  const { service, asOf, publishedAt, basedOn, sourceRevision, previous } = request;
  const objective = policy.objectiveAt(service, asOf);
  const period = periodFor(objective.calendar, asOf);
  const specs = windowSpecs(objective, asOf, period);
  const { windows, inputRows } = evaluateWindows(ingest, objective, policy.exclusions(service), specs);
  const budget = windows[0]!;
  const ppm = allowedPpm(objective);
  const earned = BigInt(budget.traffic.requests) * BigInt(ppm);
  const spent = BigInt(budget.traffic.errors) * BigInt(PPM);
  const remaining = earned - spent;
  const reasons: FreezeRecord['reasons'] = [];
  if (remaining <= 0n && earned > 0n) {
    reasons.push('budget-exhausted');
  }
  if (!hasWindowData(budget, objective)) {
    reasons.push('budget-evidence-incomplete');
  }
  return sealBudget({
    service,
    asOf,
    revision: (previous?.revision ?? 0) + 1,
    publishedAt,
    basedOn,
    previous: previous?.fingerprint ?? null,
    objective,
    period,
    balance: {
      allowedPpm: ppm,
      earnedMicros: decimal(earned),
      spentMicros: decimal(spent),
      remainingMicros: decimal(remaining),
      remainingFraction: ratio(remaining, earned),
    },
    windows,
    evidence: {
      serviceObservationRevision: ingest.serviceRevision(service),
      serviceExclusionRevision: policy.exclusionRevision(service),
      objectiveVersion: objective.version,
      sourceRevision,
      inputRows,
    },
  }, reasons);
}
