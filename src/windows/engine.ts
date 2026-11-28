import { createHash } from 'node:crypto';
import { canonical, indexAtOrAfter } from '../core/identity.js';
import type { IngestIndex } from '../ingest/index.js';
import type { CoverageGroup, Exclusion, ServiceObjective } from '../policy/model.js';
import { allowedPpm } from '../policy/model.js';
import { ExclusionIndex } from '../policy/intervals.js';
import { contributions } from './contributions.js';
import type { Contribution } from './contributions.js';
import { burnRate, decimal } from './model.js';
import type { BurnWindow, CoverageQuality, GroupCoverage, WindowQuality, WindowSpec } from './model.js';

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
  // Groups measure redundancy: a redundant probe may fall silent while the
  // rest of its group still covers the objective. Coverage is evaluated per
  // group against the sources expected in this window, so a critical group's
  // missing source cannot be excused by another group's surplus.
  const groups = contract.groups;
  if (groups !== undefined) {
    quality.coverage = coverageQuality(groups, expectedSources, quality.missingSources);
  }
  if (quality.measuredPoints > 0) {
    if (quality.missingSources.length || quality.gapCount || quality.resetCount || quality.invalidCount) {
      quality.mode = 'partial';
    } else {
      quality.mode = requests === 0n ? 'no-traffic' : 'complete';
    }
  }
  if (quality.coverage !== undefined && !quality.coverage.complete && quality.mode !== 'missing') {
    quality.mode = 'partial';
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

function coverageQuality(
  groups: readonly CoverageGroup[],
  expectedSources: readonly string[],
  missingSources: readonly string[],
): CoverageQuality {
  const expected = new Set(expectedSources);
  const missing = new Set(missingSources);
  const grouped = new Set<string>();
  const result: GroupCoverage[] = groups.map(raw => {
    // Contracts reach the engine through the objective parser, but tolerate a
    // raw group here so the derived window never carries undefined fields.
    const group = raw as Partial<CoverageGroup> & { sources: string[] };
    const critical = group.critical === true;
    const minimumSources = typeof group.minimumSources === 'number'
      ? group.minimumSources
      : critical ? group.sources.length : Math.max(1, group.sources.length - 1);
    const inWindow = group.sources.filter(source => expected.has(source)).sort();
    for (const source of group.sources) {
      grouped.add(source);
    }
    const absent = inWindow.filter(source => missing.has(source));
    const measured = inWindow.filter(source => !missing.has(source));
    // Each group is judged only against its own expected sources, so a surplus
    // in one group can never cover a shortfall in another. The group's own
    // threshold decides how many of its probes must report. A group with no
    // expected sources left (for example, all excused by an incident
    // exclusion) is vacuously satisfied, mirroring service-wide exclusions.
    const need = Math.min(minimumSources, inWindow.length);
    const satisfied = inWindow.length === 0 || measured.length >= need;
    return {
      id: group.id!,
      minimumSources,
      critical,
      expectedSources: inWindow,
      measuredSources: measured,
      missingSources: absent,
      satisfied,
    };
  });
  const ungroupedSources = expectedSources.filter(source => !grouped.has(source)).sort();
  const ungroupedMissing = ungroupedSources.filter(source => missing.has(source));
  return {
    complete: result.every(group => group.satisfied) && ungroupedMissing.length === 0,
    groups: result,
    ungroupedSources,
    ungroupedMissing,
  };
}
