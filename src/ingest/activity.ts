import { missing } from '../core/errors.js';
import { ordered } from '../core/identity.js';
import type { ServiceObjective } from '../policy/model.js';
import type { IngestIndex } from './index.js';
import type { RecordedObservation, SourceRoute, Watermark } from './model.js';

export interface ActivityBounds {
  start: number;
  end: number;
}

interface RouteActivity {
  route: SourceRoute;
  active: ActivityBounds;
  readings: number;
  firstAt: number | null;
  lastAt: number | null;
  largestSequence: number | null;
}

interface GenerationActivity {
  generation: string;
  count: number;
  firstAt: number;
  lastAt: number;
  firstSequence: number;
  largestSequence: number;
  outOfOrderArrivals: number;
}

export interface SourceActivity {
  source: string;
  bounds: ActivityBounds;
  assignments: RouteActivity[];
  generations: GenerationActivity[];
  watermarks: Watermark[];
}

function addReading(summary: RouteActivity, at: number, sequence: number): void {
  summary.readings += 1;
  summary.firstAt = summary.firstAt === null ? at : Math.min(at, summary.firstAt);
  summary.lastAt = summary.lastAt === null ? at : Math.max(at, summary.lastAt);
  summary.largestSequence = Math.max(summary.largestSequence ?? sequence, sequence);
}

function measureGeneration(ingest: IngestIndex, rows: RecordedObservation[]): GenerationActivity {
  const orderedByArrival = rows.sort((left, right) => {
    return left.receivedAt - right.receivedAt || ingest.arrivalOrder(left) - ingest.arrivalOrder(right);
  });
  const first = orderedByArrival[0]!.observation;
  const summary: GenerationActivity = {
    generation: first.generation,
    count: rows.length,
    firstAt: first.at,
    lastAt: first.at,
    firstSequence: first.sequence,
    largestSequence: first.sequence,
    outOfOrderArrivals: 0,
  };
  let arrivalSequence = first.sequence;
  let arrivalTime = first.at;
  for (const { observation } of orderedByArrival.slice(1)) {
    if (observation.at < arrivalTime || observation.sequence < arrivalSequence) {
      summary.outOfOrderArrivals += 1;
    }
    arrivalTime = Math.max(arrivalTime, observation.at);
    arrivalSequence = Math.max(arrivalSequence, observation.sequence);
    summary.firstAt = Math.min(summary.firstAt, observation.at);
    summary.lastAt = Math.max(summary.lastAt, observation.at);
    summary.firstSequence = Math.min(summary.firstSequence, observation.sequence);
    summary.largestSequence = Math.max(summary.largestSequence, observation.sequence);
  }
  return summary;
}

export function sourceActivity(ingest: IngestIndex, source: string, bounds: ActivityBounds): SourceActivity {
  const history = ingest.sourceHistory(source);
  if (history.length === 0) {
    missing('source does not have a route history');
  }
  const assignments: RouteActivity[] = [];
  const generations = new Map<string, RecordedObservation[]>();
  for (let i = 0; i < history.length; i += 1) {
    const route = history[i]!;
    const after = history[i + 1];
    const start = Math.max(bounds.start, route.effectiveAt);
    const end = Math.min(bounds.end, after?.effectiveAt ?? bounds.end);
    if (start >= end) {
      continue;
    }
    const summary: RouteActivity = {
      route,
      active: { start, end },
      readings: 0,
      firstAt: null,
      lastAt: null,
      largestSequence: null,
    };
    for (const row of ingest.readings(source, start, end)) {
      addReading(summary, row.observation.at, row.observation.sequence);
      const group = generations.get(row.observation.generation) ?? [];
      group.push(row);
      generations.set(row.observation.generation, group);
    }
    assignments.push(summary);
  }
  return {
    source,
    bounds,
    assignments,
    generations: ordered(generations.values(), rows => rows[0]!.observation.generation)
      .map(rows => measureGeneration(ingest, rows)),
    watermarks: ingest.watermarksFor(source),
  };
}

export interface ServiceSourceStatus {
  source: string;
  route: SourceRoute;
  asOf: number;
  lastReading: {
    observationAt: number;
    receivedAt: number;
    generation: string;
    sequence: number;
  } | null;
  state: 'recent' | 'silent' | 'unseen';
}

export function serviceSources(
  ingest: IngestIndex,
  contract: ServiceObjective,
  asOf: number,
): ServiceSourceStatus[] {
  const routes = new Map<string, SourceRoute>();
  for (const route of ingest.sourceHistory()) {
    if (route.effectiveAt <= asOf) {
      routes.set(route.source, route);
    }
  }
  const active = ordered(routes.values(), route => route.source);
  return active.filter(route => route.service === contract.service).map(route => {
    const last = ingest.lastReading(route.source, route.effectiveAt, asOf + 1);
    const state = last === undefined
      ? 'unseen'
      : asOf - last.observation.at > contract.maxGapMs ? 'silent' : 'recent';
    return {
      source: route.source,
      route,
      asOf,
      state,
      lastReading: last === undefined ? null : {
        observationAt: last.observation.at,
        receivedAt: last.receivedAt,
        generation: last.observation.generation,
        sequence: last.observation.sequence,
      },
    };
  });
}
