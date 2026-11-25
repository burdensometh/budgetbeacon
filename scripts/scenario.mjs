export const minute = 60_000;
export const epoch = Date.parse('2026-11-01T04:58:00Z');
export const service = 'checkout';

export function objective(overrides = {}) {
  return {
    service,
    version: 1,
    effectiveAt: epoch,
    target: 0.95,
    calendar: { kind: 'local-day', timeZone: 'America/New_York' },
    maxGapMs: 6 * minute,
    minimumRequests: 1,
    gateShortMs: 5 * minute,
    gateMaxBurn: 2,
    rules: [{
      id: 'fast',
      shortMs: 5 * minute,
      longMs: 10 * minute,
      threshold: 1.5,
      recovery: 0.8,
      severity: 'critical',
      openAfter: 1,
      resolveAfter: 1,
    }],
    ...overrides,
  };
}

export function source(name, overrides = {}) {
  return { source: name, service, effectiveAt: epoch, kind: 'probe', modulus: null, ...overrides };
}

export function probe(sequence, outcome, at = epoch + sequence * minute, name = 'edge', generation = 'g1') {
  return { source: name, generation, sequence, kind: 'probe', outcome, at };
}

export function counter(sequence, total, bad, at = epoch + sequence * minute, generation = 'g1') {
  return { source: 'proxy', generation, sequence, kind: 'counter', at, total, bad };
}

export function sampleBatch() {
  return [
    probe(0, 'good'), counter(0, 95, 90),
    probe(1, 'bad'), counter(1, 5, 94),
    probe(2, 'bad'), counter(2, 15, 98),
  ];
}

export function makeIncident(alert = null) {
  return { service, id: 'edge-incident', confirmedBy: 'operator', fromAlert: alert, note: 'Upstream outage confirmed' };
}

export function makeExclusion(overrides = {}) {
  return {
    service,
    incidentId: 'edge-incident',
    revision: 1,
    start: epoch + minute,
    end: epoch + 3 * minute,
    sources: null,
    state: 'active',
    operator: 'operator',
    reason: 'Incident samples excluded from the SLO by service policy',
    ...overrides,
  };
}

export function request(id, overrides = {}) {
  return { id, service, actor: 'release-automation', kind: 'routine', description: 'Checkout deployment', ...overrides };
}
