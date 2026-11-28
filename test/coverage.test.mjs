import assert from 'node:assert/strict';
import test from 'node:test';
import { objective as parseObjective } from '../dist/policy/model.js';
import { hasWindowData } from '../dist/windows/model.js';
import {
  counter, epoch, makeExclusion, makeIncident, minute, objective, probe, request, service, source,
} from '../scripts/scenario.mjs';
import { fixture } from './support.mjs';

function grouped(overrides = {}) {
  return objective({
    rules: [],
    groups: [
      { id: 'edge', sources: ['edge', 'edge2'], minimumSources: 1, critical: false },
      { id: 'proxy', sources: ['proxy'], minimumSources: 1, critical: true },
    ],
    ...overrides,
  });
}

async function routes(f, names) {
  for (const name of names) {
    const overrides = name === 'proxy' ? { kind: 'counter', modulus: 100 } : {};
    await f.beacon.routeSource(source(name, overrides));
  }
}

test('coverage groups reject duplicate membership and out-of-range thresholds', () => {
  const base = { ...objective(), groups: [] };
  assert.throws(
    () => parseObjective({ ...base, groups: [
      { id: 'a', sources: ['edge', 'proxy'], minimumSources: 1 },
      { id: 'b', sources: ['proxy'], minimumSources: 1 },
    ] }),
    /more than one coverage group/,
  );
  assert.throws(
    () => parseObjective({ ...base, groups: [
      { id: 'a', sources: ['edge', 'edge'], minimumSources: 1 },
    ] }),
    /duplicate/,
  );
  assert.throws(
    () => parseObjective({ ...base, groups: [
      { id: 'a', sources: ['edge'], minimumSources: 2 },
    ] }),
    /group.minimumSources/,
  );
  assert.throws(
    () => parseObjective({ ...base, groups: [
      { id: 'a', sources: ['edge'], minimumSources: 0 },
    ] }),
    /group.minimumSources/,
  );
  // A non-critical group may omit its threshold; it tolerates one silent probe.
  const parsed = parseObjective({ ...base, groups: [{ id: 'a', sources: ['edge', 'edge2'] }] });
  assert.deepEqual(parsed.groups, [
    { id: 'a', sources: ['edge', 'edge2'], minimumSources: 1, critical: false },
  ]);
});

test('a silent redundant probe does not fail the budget or the gate', async t => {
  const f = await fixture(t);
  await f.beacon.publishObjective(grouped());
  await routes(f, ['edge', 'edge2', 'proxy']);
  f.clock.advance(3 * minute);
  await f.beacon.ingest([
    probe(0, 'good'), probe(1, 'good'), probe(2, 'good'),
    counter(0, 0, 0), counter(1, 10, 0), counter(2, 20, 0),
  ]);
  const budget = await f.beacon.refresh(service);
  const window = budget.windows[0];
  assert.equal(window.quality.mode, 'partial');
  assert.equal(window.quality.coverage.complete, true);
  assert.deepEqual(window.quality.missingSources, ['edge2']);
  assert.deepEqual(window.quality.coverage.groups.map(row => [row.id, row.satisfied]), [
    ['edge', true], ['proxy', true],
  ]);
  assert.equal(budget.freeze, null);
  assert.equal(hasWindowData(window, budget.objective), true);
  const receipt = await f.beacon.issue(request('redundant-ok'));
  assert.equal(receipt.decision.result, 'approved');
  assert.equal(receipt.decision.reasons.includes('gate-window-incomplete'), false);
});

test('a critical group shortfall fails closed even when another group has surplus', async t => {
  const f = await fixture(t);
  await f.beacon.publishObjective(objective({
    rules: [],
    groups: [
      { id: 'primary', sources: ['edge', 'edge2', 'edge3'], minimumSources: 3, critical: false },
      { id: 'canary', sources: ['canary1', 'canary2'], minimumSources: 2, critical: true },
    ],
  }));
  await routes(f, ['edge', 'edge2', 'edge3', 'canary1', 'canary2']);
  f.clock.advance(3 * minute);
  await f.beacon.ingest([
    probe(0, 'good'), probe(1, 'good'), probe(2, 'good'),
    probe(0, 'good', epoch, 'edge2'), probe(0, 'good', epoch, 'edge3'),
    probe(0, 'good', epoch, 'canary1'),
  ]);
  const budget = await f.beacon.refresh(service);
  const coverage = budget.windows[0].quality.coverage;
  assert.equal(coverage.complete, false);
  const primary = coverage.groups.find(row => row.id === 'primary');
  const canary = coverage.groups.find(row => row.id === 'canary');
  assert.equal(primary.satisfied, true);
  assert.equal(canary.satisfied, false);
  assert.deepEqual(canary.missingSources, ['canary2']);
  assert.deepEqual(budget.freeze.reasons, ['budget-evidence-incomplete']);
  const receipt = await f.beacon.issue(request('critical-missing'));
  assert.equal(receipt.decision.result, 'frozen');
  assert.ok(receipt.decision.reasons.includes('budget-evidence-incomplete'));
  assert.ok(receipt.decision.reasons.includes('gate-window-incomplete'));
});

test('each group must meet its own count threshold independently', async t => {
  const f = await fixture(t);
  await f.beacon.publishObjective(objective({
    rules: [],
    groups: [{ id: 'triple', sources: ['edge', 'edge2', 'edge3'], minimumSources: 2, critical: false }],
  }));
  await routes(f, ['edge', 'edge2', 'edge3']);
  f.clock.advance(3 * minute);
  await f.beacon.ingest([
    probe(0, 'good'), probe(0, 'good', epoch, 'edge2'),
  ]);
  const twoOfThree = await f.beacon.refresh(service);
  assert.equal(twoOfThree.windows[0].quality.coverage.groups[0].satisfied, true);
  assert.equal(twoOfThree.freeze, null);
  f.clock.advance(1 * minute);
  await f.beacon.ingest([probe(3, 'good')]);
  // New ticks keep both remaining probes; the threshold still holds at 2.
  const stillTwo = await f.beacon.refresh(service);
  assert.equal(stillTwo.windows[0].quality.coverage.groups[0].satisfied, true);
  // Silence edge2 and edge3 by advancing beyond maxGap; only one measures.
  f.clock.advance(20 * minute);
  await f.beacon.ingest([probe(4, 'good')]);
  const oneOfThree = await f.beacon.refresh(service);
  assert.equal(oneOfThree.windows[0].quality.coverage.groups[0].satisfied, false);
  assert.deepEqual(oneOfThree.freeze.reasons, ['budget-evidence-incomplete']);
});

test('a service-wide exclusion may excuse a critical group without opening a hole elsewhere', async t => {
  const f = await fixture(t);
  await f.beacon.publishObjective(objective({
    rules: [],
    groups: [
      { id: 'edge', sources: ['edge', 'edge2'], minimumSources: 1, critical: false },
      { id: 'proxy', sources: ['proxy'], minimumSources: 1, critical: true },
    ],
  }));
  await routes(f, ['edge', 'edge2', 'proxy']);
  f.clock.advance(3 * minute);
  await f.beacon.ingest([
    probe(0, 'good'), probe(1, 'good'), counter(0, 95, 0), counter(1, 10, 0),
  ]);
  await f.beacon.confirmIncident(makeIncident());
  // Excuse the whole service for the incident window; every group is empty.
  await f.beacon.reviseExclusion(makeExclusion({ end: epoch + 3 * minute }));
  const budget = await f.beacon.refresh(service);
  assert.equal(budget.windows[0].quality.coverage.complete, true);
  assert.equal(budget.freeze, null);
});

test('a source counted in one group is never counted again for another group', async t => {
  const f = await fixture(t);
  await f.beacon.publishObjective(objective({
    rules: [],
    groups: [
      { id: 'left', sources: ['edge', 'edge2'], minimumSources: 2, critical: true },
      { id: 'right', sources: ['edge3', 'edge4'], minimumSources: 2, critical: true },
    ],
  }));
  await routes(f, ['edge', 'edge2', 'edge3', 'edge4']);
  f.clock.advance(3 * minute);
  // edge reports well; edge2 is silent. edge3/edge4 are both silent.
  await f.beacon.ingest([probe(0, 'good')]);
  const budget = await f.beacon.refresh(service);
  const coverage = budget.windows[0].quality.coverage;
  const left = coverage.groups.find(row => row.id === 'left');
  const right = coverage.groups.find(row => row.id === 'right');
  assert.deepEqual(left.measuredSources, ['edge']);
  assert.equal(left.satisfied, false);
  assert.deepEqual(right.measuredSources, []);
  assert.equal(right.satisfied, false);
  // The single `edge` reading appears in exactly one group's measured set.
  const measuredAcross = coverage.groups.flatMap(row => row.measuredSources);
  assert.equal(measuredAcross.filter(source => source === 'edge').length, 1);
});

test('new grouped contract keeps earlier coverage rules verifiable for old alerts and gate', async t => {
  const f = await fixture(t);
  await f.beacon.publishObjective(objective());
  await routes(f, ['edge', 'proxy']);
  f.clock.advance(3 * minute);
  await f.beacon.ingest([
    probe(0, 'good'), counter(0, 95, 90),
    probe(1, 'bad'), counter(1, 5, 94),
    probe(2, 'bad'), counter(2, 15, 98),
  ]);
  const legacy = await f.beacon.refresh(service);
  const receipt = await f.beacon.issue(request('legacy'));
  const opened = f.beacon.state.alerts.episodesFor(service, 10);
  assert.equal(legacy.windows[0].quality.coverage, undefined);

  await f.beacon.publishObjective(objective({
    version: 2,
    effectiveAt: epoch + 4 * minute,
    rules: [],
    groups: [{ id: 'edge', sources: ['edge', 'edge2'], minimumSources: 1, critical: false }],
  }));
  f.clock.advance(2 * minute);
  await f.beacon.ingest([probe(4, 'good', epoch + 4 * minute)]);
  const current = await f.beacon.refresh(service);
  assert.equal(current.objective.version, 2);
  assert.ok(current.windows[0].quality.coverage);

  await f.listen();
  const proof = await f.call('changes/legacy/proof');
  assert.equal(proof.evidence.budget, legacy.fingerprint);
  assert.equal(proof.objective.version, 1);
  assert.equal(proof.exclusions.length, 0);
  const replayed = await f.call('changes/legacy/replay');
  assert.equal(replayed.decision.decision.fingerprint, receipt.decision.fingerprint);
  assert.equal(replayed.budget.fingerprint, legacy.fingerprint);
  assert.equal(replayed.decision.entry, receipt.entry);
  assert.equal(replayed.budget.windows[0].quality.coverage, undefined);
  // The archived episode still points at the pre-group budget.
  const archived = f.beacon.state.alerts.episode(service, opened[0].id);
  assert.equal(archived.opened.budgetFingerprint, legacy.fingerprint);
});

test('grouped objectives survive restart and verify from the journal', async t => {
  const f = await fixture(t);
  await f.beacon.publishObjective(grouped());
  await routes(f, ['edge', 'edge2', 'proxy']);
  f.clock.advance(3 * minute);
  await f.beacon.ingest([probe(0, 'good'), counter(0, 95, 0), counter(1, 10, 0)]);
  const before = await f.beacon.refresh(service);
  await f.close();
  await f.open();
  const restored = f.beacon.state.budgets.require(service, before.revision);
  assert.deepEqual(restored, before);
  assert.equal(restored.objective.groups.length, 2);
  assert.equal(restored.windows[0].quality.coverage.groups[0].satisfied, true);
  const verified = await f.beacon.refresh(service);
  assert.equal(verified.fingerprint, before.fingerprint);
});

test('a tolerated silent probe keeps alert evaluation and gate admission live', async t => {
  const f = await fixture(t);
  // Keep the fast rule; add a redundant peer that never reports.
  await f.beacon.publishObjective(objective({
    groups: [
      { id: 'edge', sources: ['edge', 'edge2'], minimumSources: 1, critical: false },
      { id: 'proxy', sources: ['proxy'], minimumSources: 1, critical: true },
    ],
  }));
  await routes(f, ['edge', 'edge2', 'proxy']);
  f.clock.advance(3 * minute);
  await f.beacon.ingest([
    probe(0, 'good'), probe(1, 'good'), probe(2, 'good'),
    counter(0, 95, 0), counter(1, 5, 0), counter(2, 15, 0),
  ]);
  const budget = await f.beacon.refresh(service);
  assert.equal(budget.windows[0].quality.coverage.complete, true);
  const status = f.beacon.state.alerts.status(service)[0];
  assert.notEqual(status.evaluation.signal, 'unknown');
  assert.equal(status.evaluation.signal, 'healthy');
  const receipt = await f.beacon.issue(request('redundant-live'));
  assert.equal(receipt.decision.result, 'approved');
});
