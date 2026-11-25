import type { BudgetBalance } from '../budget/model.js';
import { invalid } from '../core/errors.js';
import { timestamp } from '../core/time.js';
import { replay } from './replay.js';

export interface Preview {
  stored: false;
  prefix: number;
  readAt: number;
  prior: string | null;
  projection: Pick<BudgetBalance, 'service' | 'asOf' | 'period' | 'objective' | 'balance' | 'windows' | 'evidence' | 'freeze'>;
}

export async function previewBudget(
  path: string,
  service: string,
  asOf: number,
  through: number,
  historical: boolean,
): Promise<Preview> {
  timestamp(asOf, 'asOf');
  const { projection, journal } = await replay(path, { through, limit: 0, after: 0 });
  if (historical && asOf > journal.head.at) {
    invalid('historical preview cannot evaluate later than its journal entry time');
  }
  const simulated = projection.calculate(service, asOf, Math.max(asOf, journal.head.at));
  const { period, objective, balance, windows, evidence, freeze } = simulated;
  return {
    stored: false,
    prefix: journal.head.seq,
    readAt: journal.head.at,
    prior: simulated.previous,
    projection: { service, asOf, period, objective, balance, windows, evidence, freeze },
  };
}
