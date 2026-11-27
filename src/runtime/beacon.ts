import { deliver } from '../alerts/delivery.js';
import type { NoticeTransport, RetryPolicy } from '../alerts/delivery.js';
import type { DeliveryAttempt } from '../alerts/model.js';
import type { BudgetBalance } from '../budget/model.js';
import { decide } from '../changegate/decide.js';
import type { ChangeRequest } from '../changegate/model.js';
import { conflict, invalid, unavailable } from '../core/errors.js';
import { noFaults } from '../core/faults.js';
import type { Boundary } from '../core/faults.js';
import { systemClock, timestamp } from '../core/time.js';
import type { Clock } from '../core/time.js';
import type { Observation, SourceRoute } from '../ingest/model.js';
import type { JournalEvent } from '../journal/events.js';
import type { Frame } from '../journal/format.js';
import { Journal } from '../journal/store.js';
import type { Exclusion, ExclusionInput, Incident, ServiceObjective } from '../policy/model.js';
import { incidentKey, PolicyIndex } from '../policy/index.js';
import { evaluateBatch } from './evaluations.js';
import type { EvaluationBatchInput } from './evaluations.js';
import { Projection } from './projection.js';
import { changesSinceBudget, describeService } from './status.js';

export interface BeaconOptions {
  journal: string;
  clock?: Clock;
  boundary?: Boundary;
  transport?: NoticeTransport;
  retry?: RetryPolicy;
  futureToleranceMs?: number;
}

class Serial {
  private tail: Promise<unknown> = Promise.resolve();

  run<T>(work: () => Promise<T>): Promise<T> {
    const result = this.tail.then(work);
    this.tail = result.catch(() => undefined);
    return result;
  }
}

const defaultRetry = { initialMs: 1_000, maximumMs: 60_000 };

export class Beacon {
  private readonly writes = new Serial();
  private readonly deliveries = new Serial();
  private accepting = true;
  private closing: Promise<void> | undefined;
  private readonly clock: Clock;
  private readonly boundary: Boundary;

  private constructor(
    readonly state: Projection,
    private readonly journal: Journal,
    private readonly options: BeaconOptions,
  ) {
    this.clock = options.clock ?? systemClock;
    this.boundary = options.boundary ?? noFaults;
  }

  static async open(options: BeaconOptions): Promise<Beacon> {
    const state = new Projection();
    const journal = await Journal.open(options.journal, frame => state.apply(frame));
    return new Beacon(state, journal, options);
  }

  status() {
    return {
      formatVersion: 1,
      ...this.journal.head(),
      recoveredBytes: this.journal.recoveredBytes,
      writable: this.accepting && this.journal.writable(),
    };
  }

  private now(): number {
    return Math.max(timestamp(this.clock.now(), 'clock'), this.journal.head().at);
  }

  serviceStatus(service: string) {
    return describeService(this.state, service, this.now());
  }

  private write<T>(work: () => Promise<T>): Promise<T> {
    if (!this.accepting) {
      unavailable('beacon is closing');
    }
    return this.writes.run(work);
  }

  publishObjective(contract: ServiceObjective) {
    return this.write(async () => {
      if (this.state.policy.prepareObjective(contract)) {
        await this.journal.append({ kind: 'objective.published', data: contract }, this.now());
      }
      return contract;
    });
  }

  routeSource(route: SourceRoute) {
    return this.write(async () => {
      this.state.policy.objectiveAt(route.service, route.effectiveAt);
      if (this.state.ingest.prepareRoute(route)) {
        await this.journal.append({ kind: 'source.routed', data: route }, this.now());
      }
      return route;
    });
  }

  ingest(rows: readonly Observation[]) {
    return this.write(async () => {
      const now = this.now();
      const result = this.state.ingest.prepare(rows, now, this.options.futureToleranceMs ?? 0);
      const frame = result.accepted.length === 0 ? null : await this.journal.append({
        kind: 'observation.recorded',
        data: result.accepted,
      }, now);
      return {
        accepted: result.accepted.length,
        duplicate: result.duplicate,
        late: result.late,
        frame: frame?.seq ?? null,
        services: Array.from(new Set(result.accepted.map(row => row.route.service))).sort(),
      };
    });
  }

  confirmIncident(input: Omit<Incident, 'confirmedAt'>) {
    return this.write(async () => {
      const current = this.state.policy.prepareIncident(input);
      if (current) {
        return current;
      }
      const now = this.now();
      this.state.policy.objectiveAt(input.service, now);
      this.state.confirmable(input);
      const record = { ...input, confirmedAt: now };
      await this.journal.append({ kind: 'incident.confirmed', data: record }, now);
      return record;
    });
  }

  reviseExclusion(input: ExclusionInput) {
    return this.write(async () => {
      const current = this.state.policy.prepareExclusion(input);
      if (current) {
        return current;
      }
      this.state.validateScope(input);
      const now = this.now();
      const record = { ...input, recordedAt: now };
      await this.journal.append({ kind: 'exclusion.revised', data: record }, now);
      return record;
    });
  }

  /**
   * Commit several exclusion revisions across services as one transaction.
   * Every input is validated (incident confirmation, contiguous revisions and
   * source ownership) before any frame is written, and the frames themselves go
   * out in a single journal write, so a conflict or failure leaves no service
   * observing any part of the submission. Retries repeat only durable work.
   */
  reviseExclusionBatch(inputs: readonly ExclusionInput[]) {
    return this.write(async () => {
      const identities = new Set<string>();
      for (const input of inputs) {
        const identity = incidentKey(input.service, input.incidentId) + ':' + input.revision;
        if (identities.has(identity)) {
          conflict('exclusions contains duplicate ' + identity);
        }
        identities.add(identity);
      }
      const now = this.now();
      const staging = new Map<string, Exclusion[]>();
      const records: Exclusion[] = [];
      for (const input of inputs) {
        const current = this.state.policy.previewExclusion(input, staging);
        if (current) {
          records.push(current);
          continue;
        }
        this.state.validateScope(input);
        records.push({ ...input, recordedAt: now });
      }
      const additions = PolicyIndex.stagedCount(staging);
      if (additions === 0) {
        return { count: inputs.length, frames: [] as number[], revisions: records };
      }
      const pending = records.filter(record =>
        staging.get(incidentKey(record.service, record.incidentId))
          ?.some(row => row.revision === record.revision),
      );
      await this.boundary('exclusion.beforeCommit', pending.map(row =>
        incidentKey(row.service, row.incidentId) + ':' + row.revision,
      ).join(','));
      const frames = await this.journal.appendBatch(
        pending.map(data => ({ event: { kind: 'exclusion.revised' as const, data }, at: now })),
      );
      return { count: inputs.length, frames: frames.map(frame => frame.seq), revisions: records };
    });
  }

  refresh(service: string, asOf?: number): Promise<BudgetBalance> {
    return this.write(() => {
      const now = this.now();
      return this.publishBudget(service, asOf ?? now, now);
    });
  }

  refreshBatch(input: EvaluationBatchInput) {
    return this.write(() => {
      const now = this.now();
      const asOf = input.asOf ?? now;
      timestamp(asOf, 'asOf');
      if (asOf > now) {
        invalid('budget evaluation time is in the future');
      }
      return evaluateBatch(input.services ?? this.state.policy.services(), asOf, service => this.publishBudget(service, asOf, now));
    });
  }

  private async publishBudget(service: string, asOf: number, now: number): Promise<BudgetBalance> {
    timestamp(asOf, 'asOf');
    if (asOf > now) {
      invalid('budget evaluation time is in the future');
    }
    const previous = this.state.budgets.latest(service);
    if (previous && asOf < previous.asOf) {
      conflict('budget evaluation time precedes the published service history');
    }
    const current = this.state.policy.objectiveAt(service, asOf);
    if (previous && changesSinceBudget(this.state, previous, current, asOf).length === 0) {
      return previous;
    }
    const draft = this.state.calculate(service, asOf, now);
    await this.boundary('budget.beforePublish', draft.fingerprint);
    await this.journal.append({ kind: 'budget.published', data: draft }, now);
    return draft;
  }

  issue(request: ChangeRequest) {
    return this.write(async () => {
      const known = this.state.gate.prepare(request);
      if (known) {
        return known;
      }
      const now = this.now();
      const budget = await this.publishBudget(request.service, now, now);
      const decision = decide(request, budget, this.state.alerts.activeCritical(request.service), now);
      await this.boundary('gate.beforeIssue', decision.fingerprint);
      const frame = await this.journal.append({ kind: 'change.issued', data: decision }, now);
      return { decision, entry: frame.seq };
    });
  }

  deliveryConfigured(): boolean {
    return this.options.transport !== undefined;
  }

  dispatch(limit: number): Promise<DeliveryAttempt[]> {
    if (!this.accepting) {
      unavailable('beacon is closing');
    }
    const transport = this.options.transport;
    if (!transport) {
      unavailable('no notification receiver is configured');
    }
    return this.deliveries.run(async () => {
      const rows = this.state.alerts.due(this.now(), limit);
      const receipts: DeliveryAttempt[] = [];
      for (const row of rows) {
        const attempt = await deliver(row, transport, { now: () => this.now() }, this.options.retry ?? defaultRetry, this.boundary);
        await this.writes.run(async () => {
          await this.journal.append({ kind: 'delivery.attempted', data: attempt }, this.now());
        });
        receipts.push(attempt);
      }
      return receipts;
    });
  }

  /** Import already validated portable v1 facts with their original receipt times. */
  importFact(event: Exclude<JournalEvent, { kind: 'budget.published' | 'delivery.attempted' | 'change.issued' }>, at: number): Promise<Frame> {
    return this.write(() => this.journal.append(event, at));
  }

  close(): Promise<void> {
    this.accepting = false;
    this.closing ??= this.deliveries.run(() => this.writes.run(() => this.journal.close()));
    return this.closing;
  }
}
