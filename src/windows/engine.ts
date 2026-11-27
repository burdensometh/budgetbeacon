import { createHash } from 'node:crypto';
import { canonical, indexAtOrAfter } from '../core/identity.js';
import type { IngestIndex } from '../ingest/index.js';
import type { Exclusion, ServiceObjective } from '../policy/model.js';
import { allowedPpm } from '../policy/model.js';
import { ExclusionIndex } from '../policy/intervals.js';
import { contributions } from './contributions.js';
import type { Contribution } from './contributions.js';
import { burnRate, decimal } from './model.js';
import type { BurnWindow, WindowQuality, WindowSpec } from './model.js';

interface MarkedContribution extends Contribution {
  excluded: boolean;
}

export interface WindowEvaluation {
  windows: BurnWindow[];
  inputRows: number;
  counters: WindowCounters;
}

/**
 * Throughput counters for one multi-window evaluation round. The legacy
 * baseline walks every window independently; the single sweep below visits
 * each contribution once and feeds the windows that actually cover it.
 */
export interface WindowCounters {
  /** Contributions produced for the sliced input (one examination each in the sweep). */
  contributionRows: number;
  /** Row examinations the legacy per-window loops would have performed. */
  repeatedRowExaminations: number;
  /** Row-to-window feed operations performed by the sweep. */
  windowFeeds: number;
  /** Canonical serializations of a contribution (cached and shared across windows). */
  canonicalEncodings: number;
  /** Route-history scans the legacy per-window expected-source builds would perform. */
  repeatedRouteScans: number;
  /** Route-history scans performed after grouping windows by their end time. */
  routeScans: number;
}

interface Accumulator {
  spec: WindowSpec;
  left: number;
  right: number;
  expectedSources: string[];
  digest: ReturnType<typeof createHash>;
  quality: WindowQuality;
  lastMeasured: Map<string, number>;
  requests: bigint;
  errors: bigint;
  excludedRequests: bigint;
  excludedErrors: bigint;
}

export function evaluateWindows(
  ingest: IngestIndex,
  contract: ServiceObjective,
  exclusions: readonly Exclusion[],
  specs: readonly WindowSpec[],
): WindowEvaluation {
  if (specs.length === 0) {
    return { windows: [], inputRows: 0, counters: emptyCounters() };
  }
  const start = Math.min(...specs.map(row => row.start));
  const end = Math.max(...specs.map(row => row.end));
  const slice = ingest.slice(contract.service, start, end);
  const exclusionIndex = new ExclusionIndex(exclusions, { start, end });
  const rows: MarkedContribution[] = contributions(slice, contract.maxGapMs).map(row => ({
    ...row,
    excluded: exclusionIndex.excludes(row.source, row.at),
  }));
  const routes = ingest.sourceHistory();

  // Windows sharing an end time share the same expected-source set, so the
  // route history is scanned once per distinct end instead of once per window.
  const expectedByEnd = new Map<number, string[]>();
  let routeScans = 0;
  for (const spec of specs) {
    const known = expectedByEnd.get(spec.end);
    if (known) {
      continue;
    }
    routeScans += 1;
    const sources = new Map<string, string>();
    for (const route of routes) {
      if (route.effectiveAt < spec.end) {
        sources.set(route.source, route.service);
      }
    }
    const expected = Array.from(sources)
      .filter(([source, service]) => service === contract.service && !exclusionIndex.excludes(source, spec.end - 1))
      .map(([source]) => source)
      .sort();
    expectedByEnd.set(spec.end, expected);
  }

  // Entries ordered by start let a single sweep maintain the set of windows
  // covering each row; binary searches still pin the exact half-open bounds.
  const entries = specs.map(spec => {
    const left = indexAtOrAfter(rows, spec.start, row => row.at);
    const right = indexAtOrAfter(rows, spec.end, row => row.at);
    const quality: WindowQuality = {
      mode: 'missing',
      expectedSources: expectedByEnd.get(spec.end)!,
      missingSources: [],
      anchorCount: 0,
      gapCount: 0,
      resetCount: 0,
      invalidCount: 0,
      wrapCount: 0,
      measuredPoints: 0,
      excludedPoints: 0,
    };
    const digest = createHash('sha256');
    digest.update('budgetbeacon/window/v1\0');
    digest.update(canonical({ spec, expectedSources: quality.expectedSources, objectiveVersion: contract.version }));
    return {
      spec,
      left,
      right,
      expectedSources: quality.expectedSources,
      digest,
      quality,
      lastMeasured: new Map<string, number>(),
      requests: 0n,
      errors: 0n,
      excludedRequests: 0n,
      excludedErrors: 0n,
    } satisfies Accumulator;
  }).sort((a, b) => a.spec.start - b.spec.start || a.spec.end - b.spec.end);

  const encoded = new WeakMap<MarkedContribution, string>();
  const encode = (row: MarkedContribution): string => {
    let text = encoded.get(row);
    if (text === undefined) {
      text = canonical(row);
      encoded.set(row, text);
    }
    return text;
  };

  let entryCursor = 0;
  const active: Accumulator[] = [];
  let windowFeeds = 0;
  let canonicalEncodings = 0;
  for (let rowIndex = 0; rowIndex < rows.length; rowIndex += 1) {
    const row = rows[rowIndex]!;
    while (entryCursor < entries.length && entries[entryCursor]!.spec.start <= row.at) {
      active.push(entries[entryCursor]!);
      entryCursor += 1;
    }
    for (let index = active.length - 1; index >= 0; index -= 1) {
      const accumulator = active[index]!;
      if (row.at >= accumulator.spec.end) {
        active.splice(index, 1);
        continue;
      }
      if (rowIndex < accumulator.left) {
        continue;
      }
      feed(accumulator, row, encode(row));
      windowFeeds += 1;
    }
    if (encoded.has(row)) {
      canonicalEncodings += 1;
    }
  }

  const byId = new Map(entries.map(accumulator => [accumulator.spec.id, finalize(accumulator, contract)]));
  const windows = specs.map(spec => byId.get(spec.id)!);
  const repeatedRowExaminations = entries.reduce((total, accumulator) => total + accumulator.right - accumulator.left, 0);
  const counters: WindowCounters = {
    contributionRows: rows.length,
    repeatedRowExaminations,
    windowFeeds,
    canonicalEncodings,
    repeatedRouteScans: specs.length * routes.length,
    routeScans,
  };
  return { windows, inputRows: slice.inputCount, counters };
}

function emptyCounters(): WindowCounters {
  return {
    contributionRows: 0,
    repeatedRowExaminations: 0,
    windowFeeds: 0,
    canonicalEncodings: 0,
    repeatedRouteScans: 0,
    routeScans: 0,
  };
}

/** Mirrors the per-row body of the original per-window accumulation loop. */
function feed(accumulator: Accumulator, row: MarkedContribution, encodedRow: string): void {
  const { digest, quality } = accumulator;
  digest.update('\n');
  digest.update(encodedRow);
  if (row.excluded) {
    accumulator.excludedRequests += BigInt(row.total);
    accumulator.excludedErrors += BigInt(row.bad);
    quality.excludedPoints += 1;
    return;
  }
  switch (row.state) {
    case 'measured':
      accumulator.requests += BigInt(row.total);
      accumulator.errors += BigInt(row.bad);
      quality.measuredPoints += 1;
      if (row.wrapped) {
        quality.wrapCount += 1;
      }
      accumulator.lastMeasured.set(row.source, row.at);
      break;
    case 'anchor':
      quality.anchorCount += 1;
      break;
    case 'gap':
      quality.gapCount += 1;
      break;
    case 'reset':
      quality.resetCount += 1;
      break;
    case 'invalid':
      quality.invalidCount += 1;
      break;
  }
}

function finalize(accumulator: Accumulator, contract: ServiceObjective): BurnWindow {
  const { spec, quality } = accumulator;
  quality.missingSources = accumulator.expectedSources.filter(source => {
    const last = accumulator.lastMeasured.get(source);
    return last === undefined || spec.end - last > contract.maxGapMs;
  });
  if (quality.measuredPoints > 0) {
    if (quality.missingSources.length || quality.gapCount || quality.resetCount || quality.invalidCount) {
      quality.mode = 'partial';
    } else {
      quality.mode = accumulator.requests === 0n ? 'no-traffic' : 'complete';
    }
  }
  return {
    ...spec,
    traffic: { requests: decimal(accumulator.requests), errors: decimal(accumulator.errors) },
    excluded: { requests: decimal(accumulator.excludedRequests), errors: decimal(accumulator.excludedErrors) },
    quality,
    burnRate: burnRate(accumulator.errors, accumulator.requests, allowedPpm(contract)),
    evidence: accumulator.digest.digest('hex'),
  };
}
