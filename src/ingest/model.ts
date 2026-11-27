import { timestamp } from '../core/time.js';
import { choice, fields, id, integer, list, object, unique } from '../core/validation.js';
import { invalid } from '../core/errors.js';

interface ObservationBase {
  source: string;
  generation: string;
  sequence: number;
  at: number;
}

export interface Probe extends ObservationBase {
  kind: 'probe';
  outcome: 'good' | 'bad';
}

export interface Counter extends ObservationBase {
  kind: 'counter';
  total: number;
  bad: number;
}

export type Observation = Probe | Counter;

/** Operator-submitted correction of one already accepted probe judgment. */
export interface ProbeCorrectionInput {
  source: string;
  generation: string;
  sequence: number;
  outcome: Probe['outcome'];
}

/** Durable correction fact. Service and event time are copied from the original probe. */
export interface ProbeCorrection extends ProbeCorrectionInput {
  service: string;
  at: number;
  previousOutcome: Probe['outcome'];
  correctedAt: number;
}

export interface SourceRoute {
  source: string;
  effectiveAt: number;
  service: string;
  kind: Observation['kind'];
  modulus: number | null;
}

export interface RecordedObservation {
  observation: Observation;
  route: SourceRoute;
  receivedAt: number;
}

export interface Watermark {
  source: string;
  generation: string;
  largestSequence: number;
  latestAt: number;
  received: number;
}

export function sourceRoute(input: unknown): SourceRoute {
  const data = object(input, 'source');
  fields(data, ['source', 'effectiveAt', 'service', 'kind', 'modulus'], 'source');
  const kind = choice(data.kind, 'source.kind', ['probe', 'counter']);
  const modulus = data.modulus == null ? null : integer(data.modulus, 'source.modulus', 2);
  if (kind === 'probe' && modulus !== null) {
    invalid('modulus applies to counters');
  }
  return {
    source: id(data.source, 'source.source'),
    effectiveAt: timestamp(data.effectiveAt, 'source.effectiveAt'),
    service: id(data.service, 'source.service'),
    kind,
    modulus,
  };
}

export function observation(input: unknown): Observation {
  const data = object(input, 'observation');
  const kind = choice(data.kind, 'observation.kind', ['probe', 'counter']);
  const shared = ['source', 'generation', 'sequence', 'at', 'kind'];
  fields(data, [...shared, ...(kind === 'probe' ? ['outcome'] : ['total', 'bad'])], 'observation');
  const base = {
    source: id(data.source, 'observation.source'),
    generation: id(data.generation, 'observation.generation'),
    sequence: integer(data.sequence, 'observation.sequence'),
    at: timestamp(data.at, 'observation.at'),
  };
  if (kind === 'probe') {
    return { ...base, kind, outcome: choice(data.outcome, 'observation.outcome', ['good', 'bad']) };
  }
  const total = integer(data.total, 'observation.total');
  return { ...base, kind, total, bad: integer(data.bad, 'observation.bad') };
}

export function observationBatch(input: unknown): Observation[] {
  const data = object(input);
  fields(data, ['observations']);
  const rows = list(data.observations, 'observations', 5_000).map(observation);
  if (rows.length === 0) {
    invalid('observations must contain at least one entry');
  }
  return rows;
}

export function recordedObservation(input: unknown): RecordedObservation {
  const data = object(input, 'recorded observation');
  fields(data, ['observation', 'route', 'receivedAt'], 'recorded observation');
  const row = observation(data.observation);
  const route = sourceRoute(data.route);
  const receivedAt = timestamp(data.receivedAt, 'receivedAt');
  if (row.source !== route.source || row.kind !== route.kind || route.effectiveAt > row.at) {
    invalid('recorded observation has an inconsistent source route');
  }
  if (row.kind === 'counter') {
    if (route.modulus === null && row.bad > row.total) {
      invalid('counter errors must not exceed total');
    }
    if (route.modulus !== null && Math.max(row.total, row.bad) >= route.modulus) {
      invalid('counter readings must be below the source modulus');
    }
  }
  return { observation: row, route, receivedAt };
}

export function recordedBatch(input: unknown): RecordedObservation[] {
  return unique(
    list(input, 'recorded observations', 5_000).map(recordedObservation),
    row => JSON.stringify([row.observation.source, row.observation.generation, row.observation.sequence]),
    'recorded observations',
  );
}

export function probeCorrectionInput(input: unknown): ProbeCorrectionInput {
  const data = object(input, 'correction');
  fields(data, ['source', 'generation', 'sequence', 'outcome'], 'correction');
  return {
    source: id(data.source, 'correction.source'),
    generation: id(data.generation, 'correction.generation'),
    sequence: integer(data.sequence, 'correction.sequence'),
    outcome: choice(data.outcome, 'correction.outcome', ['good', 'bad']),
  };
}

export function probeCorrection(input: unknown): ProbeCorrection {
  const data = object(input, 'recorded correction');
  fields(data, ['source', 'generation', 'sequence', 'outcome', 'service', 'at', 'previousOutcome', 'correctedAt'], 'recorded correction');
  const row = {
    source: id(data.source, 'correction.source'),
    generation: id(data.generation, 'correction.generation'),
    sequence: integer(data.sequence, 'correction.sequence'),
    outcome: choice(data.outcome, 'correction.outcome', ['good', 'bad']),
    service: id(data.service, 'correction.service'),
    at: timestamp(data.at, 'correction.at'),
    previousOutcome: choice(data.previousOutcome, 'correction.previousOutcome', ['good', 'bad']),
    correctedAt: timestamp(data.correctedAt, 'correction.correctedAt'),
  };
  if (row.correctedAt < row.at) {
    invalid('correction cannot be recorded before the original observation time');
  }
  return row;
}
