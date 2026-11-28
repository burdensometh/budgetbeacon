import { conflict, missing } from '../core/errors.js';
import type { BudgetBalance } from './model.js';

export interface BalanceSummary {
  service: string;
  revision: number;
  asOf: number;
  publishedAt: number;
  fingerprint: string;
  remainingMicros: string;
  freeze: string | null;
}

export class BudgetLedger {
  private byService = new Map<string, BudgetBalance[]>();
  private byFingerprint = new Map<string, BudgetBalance>();

  latest(service: string): BudgetBalance | undefined {
    return this.byService.get(service)?.at(-1);
  }

  require(service: string, revision?: number): BudgetBalance {
    const row = revision === undefined ? this.latest(service) : this.byService.get(service)?.[revision - 1];
    if (!row) {
      missing('no matching published budget for ' + service);
    }
    return row;
  }

  fingerprint(fingerprint: string): BudgetBalance {
    const row = this.byFingerprint.get(fingerprint);
    if (!row) {
      missing('budget fingerprint does not exist');
    }
    return row;
  }

  publish(record: BudgetBalance): void {
    const history = this.byService.get(record.service) ?? [];
    const last = history.at(-1);
    if (
      record.revision !== history.length + 1 ||
      record.previous !== (last?.fingerprint ?? null) ||
      (last && record.asOf < last.asOf) ||
      this.byFingerprint.has(record.fingerprint)
    ) {
      conflict('budget revision does not extend its service ledger');
    }
    history.push(record);
    this.byService.set(record.service, history);
    this.byFingerprint.set(record.fingerprint, record);
  }

  history(service: string, after: number, limit: number): BalanceSummary[] {
    return (this.byService.get(service) ?? []).slice(after, after + limit).map(row => ({
      service: row.service,
      revision: row.revision,
      asOf: row.asOf,
      publishedAt: row.publishedAt,
      fingerprint: row.fingerprint,
      remainingMicros: row.balance.remainingMicros,
      freeze: row.freeze?.fingerprint ?? null,
    }));
  }

  snapshot(): BudgetSnapshot {
    return { byService: structuredClone(this.byService) };
  }

  static restore(snapshot: BudgetSnapshot): BudgetLedger {
    const ledger = new BudgetLedger();
    ledger.byService = structuredClone(snapshot.byService);
    for (const history of ledger.byService.values()) {
      for (const balance of history) {
        ledger.byFingerprint.set(balance.fingerprint, balance);
      }
    }
    return ledger;
  }
}

export interface BudgetSnapshot {
  byService: Map<string, BudgetBalance[]>;
}
