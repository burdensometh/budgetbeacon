import { conflict, missing } from '../core/errors.js';
import { equal } from '../core/identity.js';
import type { ChangeDecision, ChangeRequest } from './model.js';

export interface IndexedDecision {
  decision: ChangeDecision;
  entry: number;
}

export class GateLedger {
  private decisions = new Map<string, IndexedDecision>();
  private byService = new Map<string, IndexedDecision[]>();

  get(id: string): IndexedDecision {
    const row = this.decisions.get(id);
    if (!row) {
      missing('change decision does not exist');
    }
    return row;
  }

  prepare(request: ChangeRequest): IndexedDecision | undefined {
    const row = this.decisions.get(request.id);
    if (row && !equal(row.decision.request, request)) {
      conflict('change request id already has different content');
    }
    return row;
  }

  issue(decision: ChangeDecision, entry: number): void {
    if (this.prepare(decision.request)) {
      conflict('change decision repeated in journal');
    }
    const stored = { decision, entry };
    this.decisions.set(decision.request.id, stored);
    const history = this.byService.get(decision.request.service) ?? [];
    history.push(stored);
    this.byService.set(decision.request.service, history);
  }

  list(service: string, after: number, limit: number): IndexedDecision[] {
    return (this.byService.get(service) ?? []).filter(row => row.entry > after).slice(0, limit);
  }

  snapshot(): GateSnapshot {
    return { decisions: structuredClone(this.decisions), byService: structuredClone(this.byService) };
  }

  static restore(snapshot: GateSnapshot): GateLedger {
    const ledger = new GateLedger();
    ledger.decisions = structuredClone(snapshot.decisions);
    ledger.byService = structuredClone(snapshot.byService);
    return ledger;
  }
}

export interface GateSnapshot {
  decisions: Map<string, IndexedDecision>;
  byService: Map<string, IndexedDecision[]>;
}
