import { AlertLedger } from '../alerts/ledger.js';
import type { AlertSnapshot } from '../alerts/ledger.js';
import { calculateBudget } from '../budget/calculate.js';
import { BudgetLedger } from '../budget/ledger.js';
import type { BudgetSnapshot } from '../budget/ledger.js';
import type { BudgetBalance } from '../budget/model.js';
import { decide } from '../changegate/decide.js';
import { GateLedger } from '../changegate/ledger.js';
import type { GateSnapshot } from '../changegate/ledger.js';
import { conflict } from '../core/errors.js';
import { equal } from '../core/identity.js';
import { IngestIndex } from '../ingest/index.js';
import type { IngestSnapshot } from '../ingest/index.js';
import type { Frame } from '../journal/format.js';
import { PolicyIndex } from '../policy/index.js';
import type { PolicySnapshot } from '../policy/index.js';
import type { Exclusion, Incident } from '../policy/model.js';

export class Projection {
  ingest = new IngestIndex();
  policy = new PolicyIndex();
  budgets = new BudgetLedger();
  alerts = new AlertLedger();
  gate = new GateLedger();
  sourceRevision = 0;
  private head = 0;

  calculate(service: string, asOf: number, publishedAt: number): BudgetBalance {
    return calculateBudget(this.ingest, this.policy, {
      service,
      asOf,
      publishedAt,
      basedOn: this.head,
      sourceRevision: this.sourceRevision,
      previous: this.budgets.latest(service),
    });
  }

  confirmable(row: Omit<Incident, 'confirmedAt'>): void {
    if (row.fromAlert !== null) {
      this.alerts.episode(row.service, row.fromAlert);
    }
  }

  validateScope(row: Pick<Exclusion, 'service' | 'sources' | 'start' | 'end'>): void {
    if (row.sources === null) {
      return;
    }
    for (const source of row.sources) {
      const history = this.ingest.sourceHistory(source);
      const assigned = history.some((route, index) => (
        route.service === row.service &&
        route.effectiveAt < row.end &&
        (history[index + 1]?.effectiveAt ?? Infinity) > row.start
      ));
      if (!assigned) {
        conflict('exclusion source ' + source + ' was outside the incident service for the interval');
      }
    }
  }

  apply(frame: Frame): void {
    const { event, seq, at } = frame;
    if (seq !== this.head + 1) {
      conflict('projection received records out of order');
    }
    switch (event.kind) {
      case 'source.routed':
        this.policy.objectiveAt(event.data.service, event.data.effectiveAt);
        this.ingest.addRoute(event.data);
        this.sourceRevision = seq;
        break;
      case 'observation.recorded':
        if (event.data.some(row => row.receivedAt !== at)) {
          conflict('observation receipt time does not match the journal');
        }
        this.ingest.record(event.data, seq);
        break;
      case 'objective.published':
        this.policy.publishObjective(event.data);
        break;
      case 'incident.confirmed':
        if (event.data.confirmedAt !== at) {
          conflict('incident confirmation time does not match the journal');
        }
        this.policy.objectiveAt(event.data.service, at);
        this.confirmable(event.data);
        this.policy.confirm(event.data);
        break;
      case 'exclusion.revised':
        if (event.data.recordedAt !== at) {
          conflict('exclusion receipt time does not match the journal');
        }
        this.validateScope(event.data);
        this.policy.revise(event.data, seq);
        break;
      case 'budget.published':
        this.publishBalance(event.data, at);
        break;
      case 'delivery.attempted':
        if (event.data.attemptedAt > at) {
          conflict('delivery time exceeds its journal time');
        }
        this.alerts.recordAttempt(event.data);
        break;
      case 'change.issued': {
        const { request } = event.data;
        const budget = this.budgets.require(request.service);
        if (budget.asOf !== event.data.issuedAt || event.data.issuedAt > at) {
          conflict('change decision refers to an inconsistent evaluation time');
        }
        const critical = this.alerts.activeCritical(request.service);
        if (!equal(decide(request, budget, critical, event.data.issuedAt), event.data)) {
          conflict('change decision does not match the budget and alert evidence');
        }
        this.gate.issue(event.data, seq);
        break;
      }
    }
    this.head = seq;
  }

  private publishBalance(record: BudgetBalance, at: number): void {
    if (record.asOf > at || !equal(this.calculate(record.service, record.asOf, at), record)) {
      conflict('budget does not match the journal evidence at publication');
    }
    this.budgets.publish(record);
    this.alerts.evaluate(record);
  }

  snapshot(): ProjectionSnapshot {
    return {
      ingest: this.ingest.snapshot(),
      policy: this.policy.snapshot(),
      budgets: this.budgets.snapshot(),
      alerts: this.alerts.snapshot(),
      gate: this.gate.snapshot(),
      sourceRevision: this.sourceRevision,
      head: this.head,
    };
  }

  static restore(snapshot: ProjectionSnapshot): Projection {
    const projection = new Projection();
    projection.ingest = IngestIndex.restore(snapshot.ingest);
    projection.policy = PolicyIndex.restore(snapshot.policy);
    projection.budgets = BudgetLedger.restore(snapshot.budgets);
    projection.alerts = AlertLedger.restore(snapshot.alerts);
    projection.gate = GateLedger.restore(snapshot.gate);
    projection.sourceRevision = snapshot.sourceRevision;
    projection.head = snapshot.head;
    return projection;
  }
}

export interface ProjectionSnapshot {
  ingest: IngestSnapshot;
  policy: PolicySnapshot;
  budgets: BudgetSnapshot;
  alerts: AlertSnapshot;
  gate: GateSnapshot;
  sourceRevision: number;
  head: number;
}
