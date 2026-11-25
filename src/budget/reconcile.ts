import { invalid } from '../core/errors.js';
import type { BurnWindow, Traffic } from '../windows/model.js';
import type { BudgetBalance } from './model.js';

export interface InputRevisions {
  objective: number;
  observations: number;
  exclusions: number;
  sources: number;
}

export interface WindowChange {
  id: string;
  before: WindowSnapshot | null;
  after: WindowSnapshot | null;
  delta: {
    requests: string;
    errors: string;
    excludedRequests: string;
    excludedErrors: string;
  };
}

export interface WindowSnapshot {
  from: number;
  through: number;
  included: Traffic;
  excluded: Traffic;
  quality: BurnWindow['quality']['mode'];
  evidence: string;
}

export interface Reconciliation {
  service: string;
  before: {
    revision: number;
    asOf: number;
    fingerprint: string;
    inputs: InputRevisions;
  };
  after: Reconciliation['before'];
  changes: ('time' | 'objective' | 'observations' | 'exclusions' | 'sources')[];
  money: {
    earnedMicros: string;
    spentMicros: string;
    remainingMicros: string;
  };
  freeze: {
    before: BudgetBalance['freeze'];
    after: BudgetBalance['freeze'];
  };
  windows: WindowChange[];
}

function summarize(row: BudgetBalance): Reconciliation['before'] {
  const { evidence } = row;
  return {
    revision: row.revision,
    fingerprint: row.fingerprint,
    asOf: row.asOf,
    inputs: {
      objective: evidence.objectiveVersion,
      observations: evidence.serviceObservationRevision,
      exclusions: evidence.serviceExclusionRevision,
      sources: evidence.sourceRevision,
    },
  };
}

function delta(before: string | undefined, after: string | undefined): string {
  return (BigInt(after ?? '0') - BigInt(before ?? '0')).toString();
}

function snapshot(window: BurnWindow | undefined): WindowSnapshot | null {
  if (!window) {
    return null;
  }
  return {
    from: window.start,
    through: window.end,
    included: window.traffic,
    excluded: window.excluded,
    quality: window.quality.mode,
    evidence: window.evidence,
  };
}

function windowChanges(before: BurnWindow[], after: BurnWindow[]): WindowChange[] {
  const original = new Map(before.map(row => [row.id, row]));
  const revised = new Map(after.map(row => [row.id, row]));
  const ids = new Set([...original.keys(), ...revised.keys()]);
  const result: WindowChange[] = [];
  for (const id of ids) {
    const old = original.get(id);
    const current = revised.get(id);
    if (old?.evidence === current?.evidence) {
      continue;
    }
    result.push({
      id,
      before: snapshot(old),
      after: snapshot(current),
      delta: {
        requests: delta(old?.traffic.requests, current?.traffic.requests),
        errors: delta(old?.traffic.errors, current?.traffic.errors),
        excludedRequests: delta(old?.excluded.requests, current?.excluded.requests),
        excludedErrors: delta(old?.excluded.errors, current?.excluded.errors),
      },
    });
  }
  return result;
}

export function reconcile(older: BudgetBalance, newer: BudgetBalance): Reconciliation {
  if (older.service !== newer.service || older.revision > newer.revision) {
    invalid('reconciliation requires ordered budget revisions for one service');
  }
  const before = summarize(older);
  const after = summarize(newer);
  const changes: Reconciliation['changes'] = [];
  if (before.asOf !== after.asOf) {
    changes.push('time');
  }
  for (const key of ['objective', 'observations', 'exclusions', 'sources'] as const) {
    if (before.inputs[key] !== after.inputs[key]) {
      changes.push(key);
    }
  }
  return {
    service: older.service,
    before,
    after,
    changes,
    money: {
      earnedMicros: delta(older.balance.earnedMicros, newer.balance.earnedMicros),
      spentMicros: delta(older.balance.spentMicros, newer.balance.spentMicros),
      remainingMicros: delta(older.balance.remainingMicros, newer.balance.remainingMicros),
    },
    freeze: { before: older.freeze, after: newer.freeze },
    windows: windowChanges(older.windows, newer.windows),
  };
}
