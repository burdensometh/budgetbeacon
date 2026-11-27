import type { IncomingMessage } from 'node:http';
import { reconcile } from '../budget/reconcile.js';
import { invalid, missing, BeaconError } from '../core/errors.js';
import { timestamp, timeSpan } from '../core/time.js';
import { fields, id, integer, integerText, object } from '../core/validation.js';
import { changeRequest } from '../changegate/model.js';
import { sourceActivity } from '../ingest/activity.js';
import { observationBatch, sourceRoute } from '../ingest/model.js';
import { digest } from '../journal/events.js';
import { traceDetail } from '../journal/trace-detail.js';
import { incidentImpact } from '../policy/impact.js';
import { exclusionInput, incidentInput, objective } from '../policy/model.js';
import type { Beacon } from '../runtime/beacon.js';
import { evaluationBatchInput } from '../runtime/evaluations.js';
import { gateProof } from '../runtime/gate-proof.js';
import { previewBudget } from '../runtime/preview.js';
import { replay, replayDecision } from '../runtime/replay.js';
import { auditWindow } from '../windows/audit.js';
import type { Query } from './request.js';
import { readJson } from './request.js';

interface Result {
  status: number;
  body: unknown;
}

export interface RequestContext {
  method: string;
  path: string[];
  query: Query;
  request: IncomingMessage;
}

type Resource = (context: RequestContext) => Result | Promise<Result>;

export interface ApiOptions {
  journal: string;
  maxBytes: number;
}

function ok(body: unknown, status = 200): Result {
  return { status, body };
}

function method(context: RequestContext, required: 'GET' | 'POST'): void {
  if (context.method !== required) {
    throw new BeaconError('method_not_allowed', 'expected ' + required, 405);
  }
}

function maxLimit(query: Query, max = 1_000): number {
  return query.int('limit', 1, max) ?? Math.min(100, max);
}

function after(query: Query): number {
  return query.int('after', 0, Number.MAX_SAFE_INTEGER) ?? 0;
}

function revision(query: Query, name = 'revision'): number | undefined {
  return query.int(name, 1, Number.MAX_SAFE_INTEGER);
}

function exactPath(path: string[], size: number): void {
  if (path.length !== size) {
    missing('unknown API resource');
  }
}

export function resources(beacon: Beacon, options: ApiOptions): Resource {
  const { state } = beacon;
  const body = (context: RequestContext): Promise<unknown> => readJson(context.request, options.maxBytes);
  function visiblePrefix(through: number | undefined): number {
    const committed = beacon.status().seq;
    if (through !== undefined && through > committed) {
      missing('requested journal entry does not exist');
    }
    return through ?? committed;
  }

  async function serviceResource(context: RequestContext): Promise<Result> {
    const { path, query } = context;
    const service = id(path[2], 'service');
    const sub = path[3];
    if (sub === 'budget' && context.method === 'POST') {
      exactPath(path, 4);
      query.allow();
      const input = object(await body(context));
      fields(input, ['asOf']);
      return ok(await beacon.refresh(service, input.asOf === undefined ? undefined : timestamp(input.asOf, 'asOf')));
    }

    method(context, 'GET');
    switch (sub) {
      case 'status':
        exactPath(path, 4);
        query.allow();
        return ok(beacon.serviceStatus(service));
      case 'objectives':
        exactPath(path, 4);
        query.allow();
        return ok({ objectives: state.policy.objectives(service) });
      case 'incidents':
        if (path.length === 4) {
          query.allow();
          return ok({ incidents: state.policy.incidentHistory(service) });
        }
        exactPath(path, 6);
        if (path[5] === 'exclusions') {
          query.allow();
          return ok({ revisions: state.policy.exclusionHistory(service, id(path[4], 'incidentId')) });
        }
        if (path[5] === 'impact') {
          query.allow('revision', 'window');
          const budget = state.budgets.require(service, revision(query));
          const selector = id(query.get('window') ?? 'budget', 'window');
          const window = budget.windows.find(row => row.id === selector);
          if (!window) {
            missing('budget does not contain the selected window');
          }
          const { projection } = await replay(options.journal, { through: budget.basedOn, limit: 0, after: 0 });
          const incident = projection.policy.incident(service, id(path[4], 'incidentId'));
          return ok(incidentImpact(projection.ingest, budget, window, incident, projection.policy.exclusions(service)));
        }
        missing('unknown incident resource');
      case 'budget':
        exactPath(path, 4);
        query.allow('revision');
        return ok(state.budgets.require(service, revision(query)));
      case 'budget-history':
        exactPath(path, 4);
        query.allow('after', 'limit');
        return ok({ revisions: state.budgets.history(service, after(query), maxLimit(query)) });
      case 'preview': {
        exactPath(path, 4);
        query.allow('asOf', 'through');
        const asOf = query.time('asOf');
        if (asOf === undefined) {
          invalid('missing query field asOf');
        }
        const historical = revision(query, 'through');
        return ok(await previewBudget(options.journal, service, asOf, visiblePrefix(historical), historical !== undefined));
      }
      case 'reconciliation': {
        exactPath(path, 4);
        query.allow('from', 'to');
        const from = revision(query, 'from');
        if (from === undefined) {
          query.require('from');
        }
        const older = state.budgets.require(service, from);
        const newer = state.budgets.require(service, revision(query, 'to'));
        return ok(reconcile(older, newer));
      }
      case 'windows': {
        exactPath(path, 4);
        query.allow('revision');
        const budget = state.budgets.require(service, revision(query));
        return ok({ fingerprint: budget.fingerprint, windows: budget.windows });
      }
      case 'window-audit': {
        exactPath(path, 4);
        query.allow('revision', 'window', 'after', 'limit');
        const budget = state.budgets.require(service, revision(query));
        const archive = await replay(options.journal, { through: budget.basedOn, limit: 0, after: 0 });
        const result = auditWindow(
          budget,
          archive.projection.ingest,
          archive.projection.policy.exclusions(service),
          id(query.require('window'), 'window'),
          after(query),
          maxLimit(query),
        );
        return ok(result);
      }
      case 'alerts': {
        exactPath(path, 4);
        query.allow('limit');
        return ok({
          status: state.alerts.status(service),
          episodes: state.alerts.episodesFor(service, maxLimit(query)),
        });
      }
      case 'changes':
        exactPath(path, 4);
        query.allow('after', 'limit');
        return ok({ decisions: state.gate.list(service, after(query), maxLimit(query)) });
      case 'observations': {
        exactPath(path, 4);
        query.allow('start', 'end', 'source', 'after', 'limit');
        const start = query.time('start') ?? 0;
        const end = query.time('end') ?? Number.MAX_SAFE_INTEGER;
        timeSpan(start, end, 'observation query');
        const page = state.ingest.page(service, {
          start, end, source: query.identifier('source'), after: after(query), limit: maxLimit(query),
        });
        return ok(page);
      }
      default:
        missing('unknown service resource');
    }
  }

  return async context => {
    const { path, query } = context;
    if (path[0] !== 'v1') {
      missing('unknown API version');
    }
    switch (path[1]) {
      case 'status':
        method(context, 'GET');
        exactPath(path, 2);
        query.allow();
        {
          const journal = beacon.status();
          return ok({ journal, notificationConfigured: beacon.deliveryConfigured() }, journal.writable ? 200 : 503);
        }
      case 'services':
        if (path.length !== 2) {
          return serviceResource(context);
        }
        method(context, 'GET');
        query.allow();
        return ok({ services: state.policy.services() });
      case 'objectives':
        method(context, 'POST');
        exactPath(path, 2);
        query.allow();
        return ok(await beacon.publishObjective(objective(await body(context))));
      case 'evaluations':
        method(context, 'POST');
        exactPath(path, 2);
        query.allow();
        return ok(await beacon.refreshBatch(evaluationBatchInput(await body(context))));
      case 'sources':
        if (path.length === 4 && path[3] === 'activity') {
          method(context, 'GET');
          query.allow('start', 'end');
          const start = query.time('start') ?? 0;
          const end = query.time('end') ?? Number.MAX_SAFE_INTEGER;
          timeSpan(start, end, 'source activity query');
          return ok(sourceActivity(state.ingest, id(path[2], 'source'), { start, end }));
        }
        exactPath(path, 2);
        if (context.method === 'GET') {
          query.allow('source');
          return ok({ routes: state.ingest.sourceHistory(query.identifier('source')) });
        }
        method(context, 'POST');
        query.allow();
        return ok(await beacon.routeSource(sourceRoute(await body(context))));
      case 'observations':
        method(context, 'POST');
        exactPath(path, 2);
        query.allow();
        return ok(await beacon.ingest(observationBatch(await body(context))));
      case 'corrections':
        exactPath(path, 2);
        if (context.method === 'GET') {
          query.allow('source');
          return ok({ corrections: state.ingest.correctionHistory(query.identifier('source')) });
        }
        method(context, 'POST');
        query.allow();
        return ok(await beacon.correctProbe(await body(context)));
      case 'watermarks':
        method(context, 'GET');
        exactPath(path, 2);
        query.allow('source');
        return ok({ watermarks: state.ingest.watermarksFor(query.identifier('source')) });
      case 'incidents':
        method(context, 'POST');
        exactPath(path, 2);
        query.allow();
        return ok(await beacon.confirmIncident(incidentInput(await body(context))));
      case 'exclusions':
        method(context, 'POST');
        exactPath(path, 2);
        query.allow();
        return ok(await beacon.reviseExclusion(exclusionInput(await body(context))));
      case 'changes':
        if (path.length === 2) {
          method(context, 'POST');
          query.allow();
          return ok(await beacon.issue(changeRequest(await body(context))));
        }
        method(context, 'GET');
        query.allow();
        if (path.length === 4 && path[3] === 'replay') {
          return ok(await replayDecision(options.journal, state.gate.get(id(path[2], 'change.id'))));
        }
        if (path.length === 4 && path[3] === 'proof') {
          return ok(await gateProof(options.journal, state.gate.get(id(path[2], 'change.id'))));
        }
        exactPath(path, 3);
        return ok(state.gate.get(id(path[2], 'change.id')));
      case 'notices':
        method(context, 'GET');
        if (path.length === 2) {
          query.allow('service');
          return ok({ pending: state.alerts.outbox(query.identifier('service')) });
        }
        exactPath(path, 3);
        query.allow();
        return ok(state.alerts.notice(digest(path[2], 'notice.id')));
      case 'dispatch': {
        method(context, 'POST');
        exactPath(path, 2);
        query.allow();
        const data = object(await body(context));
        fields(data, ['limit']);
        return ok({ attempts: await beacon.dispatch(integer(data.limit ?? 50, 'limit', 1, 1_000)) });
      }
      case 'trace': {
        method(context, 'GET');
        if (path.length === 3) {
          query.allow();
          const seq = integerText(path[2]!, 'journal entry', 1, Number.MAX_SAFE_INTEGER);
          return ok(await traceDetail(options.journal, visiblePrefix(seq)));
        }
        exactPath(path, 2);
        query.allow('after', 'limit', 'through', 'service');
        const { journal, trace } = await replay(options.journal, {
          through: visiblePrefix(revision(query, 'through')),
          service: query.identifier('service'),
          after: after(query),
          limit: maxLimit(query),
        });
        return ok({ journal, trace });
      }
      default:
        missing('unknown API resource');
    }
  };
}
