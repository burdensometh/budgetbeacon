import { DAY, timestamp, timeSpan } from '../core/time.js';
import { boolean, choice, fields, id, integer, list, number, object, string, unique } from '../core/validation.js';
import { invalid } from '../core/errors.js';

export const PPM = 1_000_000;

export type Calendar =
  | { kind: 'rolling'; durationMs: number }
  | { kind: 'local-day' | 'local-month'; timeZone: string };

export interface Rule {
  id: string;
  shortMs: number;
  longMs: number;
  threshold: number;
  recovery: number;
  openAfter: number;
  resolveAfter: number;
  severity: 'warning' | 'critical';
}

/**
 * A coverage group bundles sources that redundantly measure the same thing.
 * Each group must satisfy its own threshold within a window; a source may be
 * listed in at most one group per contract, and a critical group's shortfall
 * is never offset by surplus sources in another group.
 */
export interface CoverageGroup {
  id: string;
  sources: string[];
  /** Measured sources required among the group's expected sources in a window. */
  minimumSources: number;
  /** A shortfall in a critical group fails closed on its own. */
  critical: boolean;
}

export interface ServiceObjective {
  service: string;
  version: number;
  effectiveAt: number;
  target: number;
  calendar: Calendar;
  maxGapMs: number;
  minimumRequests: number;
  gateShortMs: number;
  gateMaxBurn: number;
  rules: Rule[];
  /** Absent on contracts published before grouped coverage existed. */
  groups?: CoverageGroup[];
}

export interface Incident {
  service: string;
  id: string;
  confirmedBy: string;
  confirmedAt: number;
  fromAlert: string | null;
  note: string;
}

export interface Exclusion {
  service: string;
  incidentId: string;
  revision: number;
  start: number;
  end: number;
  sources: string[] | null;
  state: 'active' | 'revoked';
  recordedAt: number;
  operator: string;
  reason: string;
}

export type ExclusionInput = Omit<Exclusion, 'recordedAt'>;

export function timeZone(input: unknown): string {
  const zone = string(input, 'calendar.timeZone', 100);
  try {
    return new Intl.DateTimeFormat('en', { timeZone: zone }).resolvedOptions().timeZone;
  } catch {
    invalid('calendar.timeZone must be an IANA time zone');
  }
}

function calendar(input: unknown): Calendar {
  const data = object(input, 'calendar');
  const kind = choice(data.kind, 'calendar.kind', ['rolling', 'local-day', 'local-month']);
  if (kind === 'rolling') {
    fields(data, ['kind', 'durationMs'], 'calendar');
    return { kind, durationMs: integer(data.durationMs, 'calendar.durationMs', 1, 400 * DAY) };
  }
  fields(data, ['kind', 'timeZone'], 'calendar');
  return { kind, timeZone: timeZone(data.timeZone) };
}

function rule(input: unknown): Rule {
  const data = object(input, 'rule');
  fields(data, ['id', 'shortMs', 'longMs', 'threshold', 'recovery', 'openAfter', 'resolveAfter', 'severity'], 'rule');
  const shortMs = integer(data.shortMs, 'rule.shortMs', 1, 90 * DAY);
  const longMs = integer(data.longMs, 'rule.longMs', shortMs + 1, 180 * DAY);
  const threshold = number(data.threshold, 'rule.threshold', 0.01, 100_000);
  const recovery = number(data.recovery, 'rule.recovery', 0, threshold);
  if (recovery === threshold) {
    invalid('rule.recovery must be below its opening threshold');
  }
  return {
    id: id(data.id, 'rule.id'),
    shortMs,
    longMs,
    threshold,
    recovery,
    openAfter: integer(data.openAfter, 'rule.openAfter', 1, 100),
    resolveAfter: integer(data.resolveAfter, 'rule.resolveAfter', 1, 100),
    severity: choice(data.severity, 'rule.severity', ['warning', 'critical']),
  };
}

function coverageGroup(input: unknown): CoverageGroup {
  const data = object(input, 'coverage group');
  fields(data, [
    'id', 'sources', 'probes', 'members',
    'minimumSources', 'minimum', 'minSources', 'threshold',
    'fraction', 'ratio', 'critical',
  ], 'coverage group');
  const listed = data.sources ?? data.probes ?? data.members;
  const sources = unique(
    list(listed, 'group.sources', 100).map(value => id(value, 'group.source')),
    value => value,
    'group.sources',
  ).sort();
  if (sources.length === 0) {
    invalid('group.sources must list at least one source');
  }
  const critical = data.critical === undefined ? false : boolean(data.critical, 'group.critical');
  // A redundant probe may fall silent by default: a non-critical group accepts
  // one missing source, while a critical group tolerates none.
  const fallback = critical ? sources.length : Math.max(1, sources.length - 1);
  return {
    id: id(data.id, 'group.id'),
    sources,
    minimumSources: threshold(data, sources.length, fallback),
    critical,
  };
}

function threshold(data: Record<string, unknown>, size: number, fallback: number): number {
  const counts = [data.minimumSources, data.minimum, data.minSources, data.threshold]
    .filter(value => value !== undefined);
  const fractions = [data.fraction, data.ratio].filter(value => value !== undefined);
  if (counts.length + fractions.length > 1) {
    invalid('coverage group must state one coverage threshold');
  }
  if (counts.length === 1) {
    return integer(counts[0], 'group.minimumSources', 1, size);
  }
  if (fractions.length === 1) {
    const share = number(fractions[0], 'group.fraction', 0, 1);
    if (share <= 0) {
      invalid('coverage group fraction must be above zero');
    }
    return Math.min(size, Math.max(1, Math.ceil(share * size)));
  }
  return fallback;
}

export function objective(input: unknown): ServiceObjective {
  const data = object(input, 'objective');
  fields(data, [
    'service', 'version', 'effectiveAt', 'target', 'calendar', 'maxGapMs',
    'minimumRequests', 'gateShortMs', 'gateMaxBurn', 'rules',
    'groups', 'coverage', 'probeGroups',
  ], 'objective');
  const target = number(data.target, 'objective.target', 1 / PPM, 1 - 1 / PPM);
  const ppm = Math.round(target * PPM);
  if (Math.abs(target - ppm / PPM) > 1e-12) {
    invalid('objective.target supports up to six decimal places');
  }
  // Contracts published before grouped coverage omit groups entirely so that
  // their stored form and fingerprints replay byte-for-byte.
  const declared = [data.groups, data.coverage, data.probeGroups].filter(value => value !== undefined);
  if (declared.length > 1) {
    invalid('objective must declare coverage groups once');
  }
  let groups: CoverageGroup[] | undefined;
  if (declared.length === 1) {
    groups = unique(
      list(declared[0], 'objective.groups', 50).map(coverageGroup),
      row => row.id,
      'groups',
    );
    const membership = new Map<string, string>();
    for (const group of groups) {
      for (const source of group.sources) {
        const previous = membership.get(source);
        if (previous !== undefined) {
          invalid('source ' + source + ' belongs to more than one coverage group in this contract');
        }
        membership.set(source, group.id);
      }
    }
  }
  return {
    service: id(data.service, 'objective.service'),
    version: integer(data.version, 'objective.version', 1),
    effectiveAt: timestamp(data.effectiveAt, 'objective.effectiveAt'),
    target: ppm / PPM,
    calendar: calendar(data.calendar),
    maxGapMs: integer(data.maxGapMs, 'objective.maxGapMs', 1, 30 * DAY),
    minimumRequests: integer(data.minimumRequests, 'objective.minimumRequests', 1),
    gateShortMs: integer(data.gateShortMs, 'objective.gateShortMs', 1, 90 * DAY),
    gateMaxBurn: number(data.gateMaxBurn, 'objective.gateMaxBurn', 0.01, 100_000),
    rules: unique(list(data.rules, 'objective.rules', 20).map(rule), row => row.id, 'rules'),
    ...(groups === undefined ? {} : { groups }),
  };
}

export function allowedPpm(contract: ServiceObjective): number {
  return PPM - Math.round(contract.target * PPM);
}

export function incidentInput(input: unknown): Omit<Incident, 'confirmedAt'> {
  const data = object(input, 'incident');
  fields(data, ['service', 'id', 'confirmedBy', 'fromAlert', 'note'], 'incident');
  return {
    service: id(data.service, 'incident.service'),
    id: id(data.id, 'incident.id'),
    confirmedBy: id(data.confirmedBy, 'incident.confirmedBy'),
    fromAlert: data.fromAlert == null ? null : id(data.fromAlert, 'incident.fromAlert'),
    note: string(data.note, 'incident.note', 1_000),
  };
}

export function incident(input: unknown): Incident {
  const { confirmedAt, ...rest } = object(input, 'incident');
  return { ...incidentInput(rest), confirmedAt: timestamp(confirmedAt, 'incident.confirmedAt') };
}

export function exclusionInput(input: unknown): ExclusionInput {
  const data = object(input, 'exclusion');
  fields(data, ['service', 'incidentId', 'revision', 'start', 'end', 'sources', 'state', 'operator', 'reason'], 'exclusion');
  const start = timestamp(data.start, 'exclusion.start');
  const end = timestamp(data.end, 'exclusion.end');
  timeSpan(start, end, 'exclusion');
  let sources: string[] | null = null;
  if (data.sources !== null) {
    sources = unique(list(data.sources, 'exclusion.sources', 100).map(
      value => id(value, 'exclusion.source'),
    ), value => value, 'exclusion.sources').sort();
    if (sources.length === 0) {
      invalid('exclusion.sources must be null or a nonempty list');
    }
  }
  return {
    service: id(data.service, 'exclusion.service'),
    incidentId: id(data.incidentId, 'exclusion.incidentId'),
    revision: integer(data.revision, 'exclusion.revision', 1),
    start,
    end,
    sources,
    state: choice(data.state, 'exclusion.state', ['active', 'revoked']),
    operator: id(data.operator, 'exclusion.operator'),
    reason: string(data.reason, 'exclusion.reason', 1_000),
  };
}

export function exclusion(input: unknown): Exclusion {
  const { recordedAt, ...rest } = object(input, 'exclusion');
  return { ...exclusionInput(rest), recordedAt: timestamp(recordedAt, 'exclusion.recordedAt') };
}
