import assert from 'node:assert/strict';
import test from 'node:test';
import { periodFor } from '../dist/policy/calendar.js';
import { windowSpecs } from '../dist/budget/calculate.js';
import { evaluateWindows } from '../dist/windows/engine.js';
import { replay } from '../dist/runtime/replay.js';
import { epoch, minute, objective, probe, source } from '../scripts/scenario.mjs';
import { fixture } from './support.mjs';

const service = 'checkout';

function twelveWindowContract() {
  const rules = Array.from({ length: 5 }, (unused, index) => ({
    id: 'rule-' + index,
    shortMs: (index + 2) * minute,
    longMs: (index + 7) * minute,
    threshold: 2,
    recovery: 1,
    openAfter: 1,
    resolveAfter: 1,
    severity: 'critical',
  }));
  return objective({ maxGapMs: 10 * minute, gateShortMs: minute, rules });
}

function gauge(sequence, total, bad, at) {
  return { source: 'gauge', generation: 'g1', sequence, kind: 'counter', at, total, bad };
}

const at = sequence => epoch + sequence * minute;

test('a single sweep keeps exact numerators, denominators and missing reasons across twelve overlapping windows', async t => {
  const f = await fixture(t);
  const contract = twelveWindowContract();
  const asOf = epoch + 6 * minute;
  f.clock.set(asOf);
  await f.beacon.publishObjective(contract);
  await f.beacon.routeSource(source('edge', { service }));
  await f.beacon.routeSource(source('gauge', { service, kind: 'counter', modulus: null }));
  await f.beacon.routeSource(source('silent', { service }));

  await f.beacon.ingest([
    probe(0, 'good', at(0), 'edge'),
    probe(1, 'bad', at(1), 'edge'),
    probe(2, 'good', at(2), 'edge'),
    gauge(0, 50, 5, at(0)),  // first reading of a counter stream is an anchor
    gauge(2, 60, 7, at(2)),  // sequence gap (seq 1 not yet received)
    gauge(3, 65, 8, at(3)),  // measured: requests 10, errors 1
    gauge(4, 40, 4, at(4)),  // unbounded decrease is a reset, contributes nothing
    gauge(5, 42, 6, at(5)),  // measured: requests 2, errors 2
  ]);

  const specs = windowSpecs(contract, asOf, periodFor(contract.calendar, asOf));
  assert.equal(specs.length, 12);
  const first = evaluateWindows(f.beacon.state.ingest, contract, [], specs);
  assert.equal(first.windows.length, 12);
  const seqBeforeRepair = f.beacon.status().seq;

  // One examination per contribution instead of one per covering window.
  assert.deepEqual(first.counters, {
    contributionRows: 8,
    repeatedRowExaminations: 73,
    windowFeeds: 73,
    canonicalEncodings: 8,
    repeatedRouteScans: 36,
    routeScans: 1,
  });
  assert.ok(first.counters.contributionRows * 2 <= first.counters.repeatedRowExaminations);
  // Every legacy per-window feed is still performed exactly once.
  assert.equal(first.counters.windowFeeds, first.counters.repeatedRowExaminations);

  const byId = new Map(first.windows.map(window => [window.id, window]));
  const budget = byId.get('budget');
  // Numerator/denominator are exact integer strings across three probes and
  // two measured counter deltas (gauge3: 10/1, gauge5: 2/2): requests 10, errors 4.
  assert.deepEqual(budget.traffic, { requests: '10', errors: '4' });
  assert.deepEqual(budget.excluded, { requests: '0', errors: '0' });
  assert.equal(budget.quality.mode, 'partial');
  assert.deepEqual(budget.quality.missingSources, ['silent']);
  assert.equal(budget.quality.anchorCount, 1);
  assert.equal(budget.quality.gapCount, 1);
  assert.equal(budget.quality.resetCount, 1);
  assert.equal(budget.quality.invalidCount, 0);
  assert.equal(budget.quality.measuredPoints, 5);

  // Short windows only see the tail; the silent source plus a stale edge are missing.
  const oneMinute = byId.get('rolling:60000');
  assert.deepEqual(oneMinute.traffic, { requests: '2', errors: '2' });
  assert.deepEqual(oneMinute.quality.missingSources, ['edge', 'silent']);
  assert.equal(oneMinute.quality.measuredPoints, 1);
  assert.equal(oneMinute.quality.resetCount, 0);

  // A window that begins inside the reset records its missing reason precisely.
  const twoMinute = byId.get('rolling:120000');
  assert.deepEqual(twoMinute.traffic, { requests: '2', errors: '2' });
  assert.equal(twoMinute.quality.resetCount, 1);
  assert.deepEqual(twoMinute.quality.missingSources, ['edge', 'silent']);

  // Late, out-of-order arrival repairs the sequence gap without republishing history.
  await f.beacon.ingest([gauge(1, 55, 6, at(1))]);
  const repaired = evaluateWindows(f.beacon.state.ingest, contract, [], specs);
  const repairedBudget = repaired.windows.find(window => window.id === 'budget');
  assert.deepEqual(repairedBudget.traffic, { requests: '20', errors: '6' });
  assert.equal(repairedBudget.quality.gapCount, 0);
  assert.equal(repairedBudget.quality.anchorCount, 1);
  assert.equal(repairedBudget.quality.resetCount, 1);
  assert.equal(repairedBudget.quality.measuredPoints, 7);
  assert.deepEqual(repairedBudget.quality.missingSources, ['silent']);
  const repairedFourMinute = repaired.windows.find(window => window.id === 'rolling:240000');
  assert.deepEqual(repairedFourMinute.traffic, { requests: '13', errors: '4' });
  assert.equal(repairedFourMinute.quality.gapCount, 0);

  // Exemptions union before accounting: the bad probe and the reset are excused,
  // so resets no longer appear as quality defects inside excluded windows.
  await f.beacon.confirmIncident({ service, id: 'incident', confirmedBy: 'op', fromAlert: null, note: 'n' });
  await f.beacon.confirmIncident({ service, id: 'incident-2', confirmedBy: 'op', fromAlert: null, note: 'n' });
  await f.beacon.reviseExclusion({
    service, incidentId: 'incident', revision: 1, start: at(1), end: at(2),
    sources: ['edge'], state: 'active', recordedAt: asOf, operator: 'op', reason: 'x',
  });
  await f.beacon.reviseExclusion({
    service, incidentId: 'incident-2', revision: 1, start: at(4), end: at(5),
    sources: ['gauge'], state: 'active', recordedAt: asOf, operator: 'op', reason: 'x',
  });
  const excused = evaluateWindows(
    f.beacon.state.ingest,
    contract,
    f.beacon.state.policy.exclusions(service),
    specs,
  );
  const excusedBudget = excused.windows.find(window => window.id === 'budget');
  assert.deepEqual(excusedBudget.traffic, { requests: '19', errors: '5' });
  assert.deepEqual(excusedBudget.excluded, { requests: '1', errors: '1' });
  assert.equal(excusedBudget.quality.excludedPoints, 2);
  assert.equal(excusedBudget.quality.resetCount, 0);
  assert.equal(excusedBudget.quality.measuredPoints, 6);
  assert.deepEqual(excusedBudget.quality.missingSources, ['silent']);
  const excusedTwoMinute = excused.windows.find(window => window.id === 'rolling:120000');
  assert.equal(excusedTwoMinute.quality.resetCount, 0);
  assert.equal(excusedTwoMinute.quality.excludedPoints, 1);

  // Replay through the durable journal reproduces the window fingerprints:
  // the historical prefix matches the pre-repair evaluation, and the full
  // replayed journal matches the final exempted evaluation.
  await f.close();
  const historical = await replay(f.journal, { through: seqBeforeRepair, limit: 0, after: 0 });
  const historicalWindows = evaluateWindows(historical.projection.ingest, contract, [], specs);
  assert.deepEqual(
    historicalWindows.windows.map(window => window.evidence),
    first.windows.map(window => window.evidence),
  );
  const replayed = await replay(f.journal, { after: 0, limit: 0 });
  const again = evaluateWindows(
    replayed.projection.ingest,
    contract,
    replayed.projection.policy.exclusions(service),
    specs,
  );
  assert.deepEqual(
    again.windows.map(window => window.evidence),
    excused.windows.map(window => window.evidence),
  );
});
