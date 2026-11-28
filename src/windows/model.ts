import type { Interval } from '../policy/calendar.js';
import type { ServiceObjective } from '../policy/model.js';
import { allowedPpm, PPM } from '../policy/model.js';

export interface WindowSpec extends Interval {
  id: string;
}

export interface Traffic {
  requests: string;
  errors: string;
}

export interface WindowQuality {
  mode: 'complete' | 'missing' | 'partial' | 'no-traffic';
  expectedSources: string[];
  missingSources: string[];
  anchorCount: number;
  gapCount: number;
  resetCount: number;
  invalidCount: number;
  wrapCount: number;
  measuredPoints: number;
  excludedPoints: number;
  /** Present only for objectives that declare coverage groups. */
  coverage?: CoverageQuality;
}

export interface GroupCoverage {
  id: string;
  minimumSources: number;
  critical: boolean;
  expectedSources: string[];
  measuredSources: string[];
  missingSources: string[];
  satisfied: boolean;
}

export interface CoverageQuality {
  /** Every expected source is accounted for at its group's threshold. */
  complete: boolean;
  groups: GroupCoverage[];
  /** Expected sources that belong to no group must all report. */
  ungroupedSources: string[];
  ungroupedMissing: string[];
}

export interface BurnWindow extends WindowSpec {
  traffic: Traffic;
  excluded: Traffic;
  quality: WindowQuality;
  burnRate: number | null;
  evidence: string;
}

export function decimal(value: bigint): string {
  return value.toString(10);
}

export function ratio(numerator: bigint, denominator: bigint): number | null {
  if (denominator === 0n) {
    return null;
  }
  return Number(numerator) / Number(denominator);
}

export function burnRate(errors: bigint, requests: bigint, ppm: number): number | null {
  return ratio(errors * BigInt(PPM), requests * BigInt(ppm));
}

export function hasWindowData(window: BurnWindow, contract: ServiceObjective): boolean {
  if (BigInt(window.traffic.requests) < BigInt(contract.minimumRequests)) {
    return false;
  }
  const { quality } = window;
  const coverage = quality.coverage;
  if (coverage === undefined) {
    return quality.mode === 'complete';
  }
  // Objectives without coverage groups keep the original completeness rule;
  // grouped contracts admit a window that is merely `partial` because a
  // redundant probe is silent, provided every group still meets its threshold.
  if (quality.gapCount || quality.resetCount || quality.invalidCount) {
    return false;
  }
  return quality.mode !== 'missing' && coverage.complete;
}

export function burnCompare(window: BurnWindow, contract: ServiceObjective, threshold: number): -1 | 0 | 1 {
  // Thresholds are JSON numbers. Convert the shortest round-trip decimal to an exact fraction.
  const [coefficient, exponent = '0'] = threshold.toString().split('e');
  const [whole = '', fraction = ''] = coefficient!.split('.');
  const shift = Number(exponent) - fraction.length;
  const scaled = BigInt(whole + fraction);
  const numerator = scaled * (shift >= 0 ? 10n ** BigInt(shift) : 1n);
  const denominator = shift < 0 ? 10n ** BigInt(-shift) : 1n;
  const actual = BigInt(window.traffic.errors) * BigInt(PPM) * denominator;
  const limit = BigInt(window.traffic.requests) * BigInt(allowedPpm(contract)) * numerator;
  return actual < limit ? -1 : actual > limit ? 1 : 0;
}
