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
}

export function evaluateWindows(
  ingest: IngestIndex,
  contract: ServiceObjective,
  exclusions: readonly Exclusion[],
  specs: readonly WindowSpec[],
): WindowEvaluation {
  if (specs.length === 0) {
    return { windows: [], inputRows: 0 };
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
  const windows = specs.map(spec => {
    const left = indexAtOrAfter(rows, spec.start, row => row.at);
    const right = indexAtOrAfter(rows, spec.end, row => row.at);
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
    return accumulate(rows, left, right, spec, expected, contract);
  });
  return { windows, inputRows: slice.inputCount };
}

function accumulate(
  rows: readonly MarkedContribution[],
  left: number,
  right: number,
  spec: WindowSpec,
  expectedSources: string[],
  contract: ServiceObjective,
): BurnWindow {
  const digest = createHash('sha256');
  digest.update('budgetbeacon/window/v1\0');
  digest.update(canonical({ spec, expectedSources, objectiveVersion: contract.version }));
  const quality: WindowQuality = {
    mode: 'missing',
    expectedSources,
    missingSources: [],
    anchorCount: 0,
    gapCount: 0,
    resetCount: 0,
    invalidCount: 0,
    wrapCount: 0,
    measuredPoints: 0,
    excludedPoints: 0,
  };
  const lastMeasured = new Map<string, number>();
  let requests = 0n;
  let errors = 0n;
  let excludedRequests = 0n;
  let excludedErrors = 0n;
  for (let index = left; index < right; index += 1) {
    const row = rows[index]!;
    digest.update('\n');
    digest.update(canonical(row));
    if (row.excluded) {
      excludedRequests += BigInt(row.total);
      excludedErrors += BigInt(row.bad);
      quality.excludedPoints += 1;
      continue;
    }
    switch (row.state) {
      case 'measured':
        requests += BigInt(row.total);
        errors += BigInt(row.bad);
        quality.measuredPoints += 1;
        if (row.wrapped) {
          quality.wrapCount += 1;
        }
        lastMeasured.set(row.source, row.at);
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
  quality.missingSources = expectedSources.filter(source => {
    const last = lastMeasured.get(source);
    return last === undefined || spec.end - last > contract.maxGapMs;
  });
  if (quality.measuredPoints > 0) {
    if (quality.missingSources.length || quality.gapCount || quality.resetCount || quality.invalidCount) {
      quality.mode = 'partial';
    } else {
      quality.mode = requests === 0n ? 'no-traffic' : 'complete';
    }
  }
  return {
    ...spec,
    traffic: { requests: decimal(requests), errors: decimal(errors) },
    excluded: { requests: decimal(excludedRequests), errors: decimal(excludedErrors) },
    quality,
    burnRate: burnRate(errors, requests, allowedPpm(contract)),
    evidence: digest.digest('hex'),
  };
}
