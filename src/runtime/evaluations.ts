import type { BudgetBalance } from '../budget/model.js';
import { BeaconError, invalid } from '../core/errors.js';
import { timestamp } from '../core/time.js';
import { fields, id, list, object, unique } from '../core/validation.js';

export interface EvaluationBatchInput {
  services?: string[];
  asOf?: number;
}

export interface EvaluationSuccess {
  service: string;
  revision: number;
  fingerprint: string;
  remainingMicros: string;
  frozen: boolean;
}

export interface EvaluationFailure {
  service: string;
  code: string;
  message: string;
}

export interface EvaluationBatch {
  asOf: number;
  evaluated: EvaluationSuccess[];
  skipped: EvaluationFailure[];
}

export function evaluationBatchInput(input: unknown): EvaluationBatchInput {
  const data = object(input);
  fields(data, ['services', 'asOf']);
  let services: string[] | undefined;
  if (data.services !== undefined) {
    services = unique(list(data.services, 'services', 500).map(
      value => id(value, 'service'),
    ), value => value, 'services');
    if (services.length === 0) {
      invalid('a service selection must contain at least one service');
    }
  }
  return {
    services,
    asOf: data.asOf === undefined ? undefined : timestamp(data.asOf, 'asOf'),
  };
}

function success(budget: BudgetBalance): EvaluationSuccess {
  return {
    service: budget.service,
    revision: budget.revision,
    fingerprint: budget.fingerprint,
    remainingMicros: budget.balance.remainingMicros,
    frozen: budget.freeze !== null,
  };
}

export async function evaluateBatch(
  services: readonly string[],
  asOf: number,
  publish: (service: string) => Promise<BudgetBalance>,
): Promise<EvaluationBatch> {
  const evaluated: EvaluationSuccess[] = [];
  const skipped: EvaluationFailure[] = [];
  for (const service of services) {
    try {
      evaluated.push(success(await publish(service)));
    } catch (error) {
      if (!(error instanceof BeaconError) || error.status >= 500) {
        throw error;
      }
      skipped.push({ service, code: error.code, message: error.message });
    }
  }
  return { asOf, evaluated, skipped };
}
