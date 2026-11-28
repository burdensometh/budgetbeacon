import assert from 'node:assert/strict';
import test from 'node:test';
import { ContributionContract } from '../dist/windows/contract.js';
import { epoch, counter, makeExclusion, makeIncident, minute, service } from '../scripts/scenario.mjs';
import { fixture, seed } from './support.mjs';

// A counter increment whose event time sits on an exemption boundary. The
// budget accounting, window audit and incident impact entries must select the
// same contribution at the same time and reach the same exemption verdict.
test('the three entries converge on one contribution and one exemption verdict across a boundary', async t => {
  const f = await fixture(t);
  await seed(f);
  await f.beacon.confirmIncident(makeIncident());
  await f.beacon.confirmIncident({ ...makeIncident(), id: 'overlap' });
  // The exclusion ends exactly at epoch + 3min: half-open [start, end), so the
  // increment at epoch + 2min is exempt while the next increment at epoch +
  // 4min is admitted even though it continues the same counter stream.
  await f.beacon.reviseExclusion(makeExclusion({
    start: epoch + minute,
    end: epoch + 3 * minute,
    sources: ['proxy'],
  }));
  await f.beacon.reviseExclusion(makeExclusion({
    incidentId: 'overlap',
    start: epoch + 2 * minute,
    end: epoch + 3 * minute,
    sources: ['proxy'],
  }));
  f.clock.advance(2 * minute);
  await f.beacon.ingest([counter(3, 18, 99, epoch + 4 * minute)]);
  const budget = await f.beacon.refresh(service);
  const window = budget.windows.find(row => row.id === 'budget');

  // Entry 1: budget accounting excluded the two in-boundary increments once.
  assert.equal(window.excluded.requests, '20');
  assert.equal(window.traffic.requests, '6');

  await f.listen();
  // Entry 2: window audit replays the same rows and marks the same points.
  const audit = await f.call(`services/${service}/window-audit?revision=${budget.revision}&window=budget`);
  const proxyAudit = audit.rows
    .filter(row => row.source === 'proxy' && row.state !== 'anchor')
    .sort((a, b) => a.at - b.at);
  assert.deepEqual(proxyAudit.map(row => [row.at, row.excluded, row.total]), [
    [epoch + minute, true, 10],
    [epoch + 2 * minute, true, 10],
    [epoch + 4 * minute, false, 3],
  ]);
  const boundary = proxyAudit.find(row => row.at === epoch + 2 * minute);
  assert.deepEqual(boundary.incidents, ['edge-incident', 'overlap']);
  const admitted = proxyAudit.find(row => row.at === epoch + 4 * minute);
  assert.equal(admitted.excluded, false);
  assert.deepEqual(admitted.incidents, []);

  // Entry 3: incident impact shares the verdict but keeps its own ledger math.
  const impact = await f.call(`services/${service}/incidents/edge-incident/impact`);
  const proxyImpact = impact.affected.find(row => row.source === 'proxy');
  assert.equal(proxyImpact.covered.requests, '20');
  assert.equal(proxyImpact.shared.requests, '10');
  assert.equal(proxyImpact.unique.requests, '10');
  assert.equal(impact.total.covered.requests, '20');
  assert.equal(impact.total.shared.requests, '10');
  assert.equal(impact.total.unique.requests, '10');
});

test('one contract produces identical verdicts when scoped to different exclusions', async t => {
  const f = await fixture(t);
  await seed(f);
  const budget = await f.beacon.refresh(service);
  const window = budget.windows.find(row => row.id === 'budget');
  const exclusions = [{
    service,
    incidentId: 'edge-incident',
    revision: 1,
    start: epoch + minute,
    end: epoch + 3 * minute,
    sources: ['proxy'],
    state: 'active',
    operator: 'operator',
    reason: 'boundary',
  }];
  const base = ContributionContract.forBudget(
    f.beacon.state.ingest,
    service,
    budget.objective.maxGapMs,
    budget.windows,
    budget.asOf,
    exclusions,
  );
  const selected = base.inWindow(window);
  // The same row identity is selected whether or not any scope is applied.
  const rescoped = base.scopedTo([]).inWindow(window);
  assert.deepEqual(
    selected.map(row => row.observationId),
    rescoped.map(row => row.observationId),
  );
  const exemptAt = epoch + 2 * minute;
  assert.equal(base.isExcluded('proxy', exemptAt, window), true);
  assert.equal(base.scopedTo([]).isExcluded('proxy', exemptAt, window), false);
  // Source-scoped exclusion never touches another source at the same instant.
  assert.equal(base.isExcluded('edge', exemptAt, window), false);
});
