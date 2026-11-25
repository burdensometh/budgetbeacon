import type { Contribution } from './contributions.js';
import type { BurnWindow } from './model.js';

interface Endpoint {
  at: number;
  observationId: string;
}

export interface ContinuityGap {
  cause: 'elapsed' | 'counter-gap' | 'counter-reset' | 'counter-invalid';
  from: number | null;
  at: number;
  observationId: string;
  predecessorId: string | null;
}

interface SourceEvidence {
  source: string;
  availability: 'recent' | 'silent' | 'absent' | 'outside-expected-set';
  expected: boolean;
  first: Endpoint | null;
  last: Endpoint | null;
  normalizedRequests: string;
  normalizedErrors: string;
  excludedPoints: number;
  gaps: number;
  lastGaps: ContinuityGap[];
}

interface SourceState {
  summary: SourceEvidence;
  requests: bigint;
  errors: bigint;
}

const gapLimit = 8;

function recordGap(source: SourceEvidence, gap: ContinuityGap): void {
  source.gaps += 1;
  source.lastGaps.push(gap);
  if (source.lastGaps.length > gapLimit) {
    source.lastGaps.shift();
  }
}

function sourceState(source: string, expected: boolean): SourceState {
  return {
    requests: 0n,
    errors: 0n,
    summary: {
      source,
      availability: 'outside-expected-set',
      expected,
      first: null,
      last: null,
      normalizedRequests: '0',
      normalizedErrors: '0',
      excludedPoints: 0,
      gaps: 0,
      lastGaps: [],
    },
  };
}

function diagnose(state: SourceState, row: Contribution & { excluded: boolean }, maxGapMs: number): void {
  const { summary } = state;
  if (row.excluded) {
    summary.excludedPoints += 1;
    return;
  }
  if (row.state === 'anchor') {
    return;
  }
  if (row.state !== 'measured') {
    const cause = row.state === 'gap'
      ? 'counter-gap'
      : row.state === 'reset' ? 'counter-reset' : 'counter-invalid';
    recordGap(summary, {
      cause,
      from: null,
      at: row.at,
      observationId: row.observationId,
      predecessorId: row.predecessorId,
    });
    return;
  }
  if (summary.last && row.at - summary.last.at > maxGapMs) {
    recordGap(summary, {
      cause: 'elapsed',
      from: summary.last.at,
      at: row.at,
      observationId: row.observationId,
      predecessorId: summary.last.observationId,
    });
  }
  const point = { at: row.at, observationId: row.observationId };
  summary.first ??= point;
  summary.last = point;
  state.requests += BigInt(row.total);
  state.errors += BigInt(row.bad);
}

export interface ContinuityReport {
  from: number;
  through: number;
  freshnessMs: number;
  rows: SourceEvidence[];
}

export function continuityReport(
  rows: Iterable<Contribution & { excluded: boolean }>,
  window: BurnWindow,
  maxGapMs: number,
): ContinuityReport {
  const state = new Map<string, SourceState>();
  for (const expected of window.quality.expectedSources) {
    state.set(expected, sourceState(expected, true));
  }
  for (const row of rows) {
    const current = state.get(row.source) ?? sourceState(row.source, false);
    state.set(row.source, current);
    diagnose(current, row, maxGapMs);
  }
  const result: SourceEvidence[] = [];
  for (const value of state.values()) {
    const summary = value.summary;
    if (summary.expected) {
      if (summary.last === null) {
        summary.availability = 'absent';
      } else if (window.end - summary.last.at > maxGapMs) {
        summary.availability = 'silent';
      } else {
        summary.availability = 'recent';
      }
    }
    summary.normalizedRequests = value.requests.toString();
    summary.normalizedErrors = value.errors.toString();
    result.push(summary);
  }
  result.sort((left, right) => left.source < right.source ? -1 : left.source > right.source ? 1 : 0);
  return { from: window.start, through: window.end, freshnessMs: maxGapMs, rows: result };
}
