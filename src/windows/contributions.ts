import { observationKey, counterStream } from '../ingest/index.js';
import type { ObservationSlice } from '../ingest/index.js';
import type { Counter, RecordedObservation } from '../ingest/model.js';

export interface Contribution {
  at: number;
  source: string;
  observationId: string;
  predecessorId: string | null;
  total: number;
  bad: number;
  state: 'measured' | 'anchor' | 'reset' | 'invalid' | 'gap';
  wrapped: boolean;
}

type RecordedCounter = RecordedObservation & { observation: Counter };

export function contributions(input: ObservationSlice, maxGapMs: number): Contribution[] {
  const previous = new Map(input.predecessors);
  const output: Contribution[] = [];
  for (const row of input.rows) {
    const obs = row.observation;
    const common = {
      at: obs.at,
      source: obs.source,
      observationId: observationKey(obs),
    };
    if (obs.kind === 'probe') {
      output.push({
        ...common,
        predecessorId: null,
        total: 1,
        bad: obs.outcome === 'bad' ? 1 : 0,
        state: 'measured',
        wrapped: false,
      });
      continue;
    }
    const stream = counterStream(row);
    const before = previous.get(stream);
    const current = row as RecordedCounter;
    if (!before || obs.sequence > before.observation.sequence) {
      previous.set(stream, current);
    }
    output.push({
      ...common,
      predecessorId: before ? observationKey(before.observation) : null,
      ...counterDelta(before?.observation, obs, row.route.modulus, maxGapMs),
    });
  }
  return output;
}

function empty(state: Contribution['state']): Pick<Contribution, 'total' | 'bad' | 'state' | 'wrapped'> {
  return { total: 0, bad: 0, state, wrapped: false };
}

function counterDelta(
  previous: Counter | undefined,
  current: Counter,
  modulus: number | null,
  maxGapMs: number,
): Pick<Contribution, 'total' | 'bad' | 'state' | 'wrapped'> {
  if (previous === undefined) {
    return empty('anchor');
  }
  if (current.sequence <= previous.sequence) {
    return empty('invalid');
  }
  if (current.at - previous.at > maxGapMs || current.sequence !== previous.sequence + 1) {
    return empty('gap');
  }
  const totalDelta = current.total - previous.total;
  const badDelta = current.bad - previous.bad;
  const wrapped = totalDelta < 0 || badDelta < 0;
  if (wrapped && modulus === null) {
    return empty('reset');
  }
  const total = totalDelta < 0 ? totalDelta + modulus! : totalDelta;
  const bad = badDelta < 0 ? badDelta + modulus! : badDelta;
  if (bad > total) {
    return empty('invalid');
  }
  return { total, bad, state: 'measured', wrapped };
}
