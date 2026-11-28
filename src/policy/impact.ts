import type { BudgetBalance } from '../budget/model.js';
import type { IngestIndex } from '../ingest/index.js';
import { ContributionContract } from '../windows/contract.js';
import type { BurnWindow } from '../windows/model.js';
import type { Contribution } from '../windows/contributions.js';
import type { Exclusion, Incident } from './model.js';

interface ImpactAmount {
  points: bigint;
  requests: bigint;
  errors: bigint;
}

interface ImpactBySource {
  source: string;
  covered: ImpactAmount;
  shared: ImpactAmount;
}

interface ImpactNumbers {
  points: string;
  requests: string;
  errors: string;
}

interface SourceImpact {
  source: string;
  covered: ImpactNumbers;
  shared: ImpactNumbers;
  unique: ImpactNumbers;
}

export interface IncidentImpact {
  incident: Incident;
  exclusion: Exclusion | null;
  budgetFingerprint: string;
  window: BurnWindow;
  affected: SourceImpact[];
  total: Omit<SourceImpact, 'source'>;
}

function empty(): ImpactAmount {
  return { points: 0n, requests: 0n, errors: 0n };
}

function add(left: ImpactAmount, right: ImpactAmount): void {
  left.points += right.points;
  left.requests += right.requests;
  left.errors += right.errors;
}

function quantity(row: Contribution): ImpactAmount {
  return { points: 1n, requests: BigInt(row.total), errors: BigInt(row.bad) };
}

function subtract(left: ImpactAmount, right: ImpactAmount): ImpactAmount {
  return {
    points: left.points - right.points,
    requests: left.requests - right.requests,
    errors: left.errors - right.errors,
  };
}

function amounts(row: ImpactAmount): ImpactNumbers {
  return {
    points: row.points.toString(),
    requests: row.requests.toString(),
    errors: row.errors.toString(),
  };
}

function format(covered: ImpactAmount, shared: ImpactAmount): IncidentImpact['total'] {
  return { covered: amounts(covered), shared: amounts(shared), unique: amounts(subtract(covered, shared)) };
}

function affectedContributions(
  ingest: IngestIndex,
  budget: BudgetBalance,
  window: BurnWindow,
  exclusion: Exclusion,
  exclusions: readonly Exclusion[],
): ImpactBySource[] {
  // The same selected contributions the budget and audit entries use; only the
  // exemption scopes differ. scopedTo never re-slices or re-selects a row.
  const base = ContributionContract.forBudget(
    ingest,
    budget.service,
    budget.objective.maxGapMs,
    budget.windows,
    budget.asOf,
    exclusions,
  );
  const own = base.scopedTo([exclusion]);
  const others = base.scopedTo(exclusions.filter(row => row.incidentId !== exclusion.incidentId));
  const affected = new Map<string, ImpactBySource>();
  for (const row of base.inWindow(window)) {
    if (!own.isExcluded(row.source, row.at, window)) {
      continue;
    }
    const source = affected.get(row.source) ?? { source: row.source, covered: empty(), shared: empty() };
    const measured = quantity(row);
    add(source.covered, measured);
    if (others.isExcluded(row.source, row.at, window)) {
      add(source.shared, measured);
    }
    affected.set(row.source, source);
  }
  return Array.from(affected.values()).sort((a, b) => (a.source < b.source ? -1 : a.source > b.source ? 1 : 0));
}

export function incidentImpact(
  ingest: IngestIndex,
  budget: BudgetBalance,
  window: BurnWindow,
  incident: Incident,
  exclusions: readonly Exclusion[],
): IncidentImpact {
  const exclusion = exclusions.find(row => row.incidentId === incident.id) ?? null;
  const scoped = exclusion === null || exclusion.state === 'revoked'
    ? [] : affectedContributions(ingest, budget, window, exclusion, exclusions);
  const covered = empty();
  const shared = empty();
  for (const source of scoped) {
    add(covered, source.covered);
    add(shared, source.shared);
  }
  return {
    incident,
    exclusion,
    budgetFingerprint: budget.fingerprint,
    window,
    affected: scoped.map(row => ({ source: row.source, ...format(row.covered, row.shared) })),
    total: format(covered, shared),
  };
}
