import assert from 'node:assert/strict';
import test from 'node:test';
import { periodFor } from '../dist/policy/calendar.js';
import { hours, instant } from './time-values.mjs';
import { counter, epoch, makeExclusion, makeIncident, minute, objective, probe, sampleBatch, service, source } from '../scripts/scenario.mjs';
import { fixture, seed } from './support.mjs';

test('batch validation is atomic, observations are idempotent, watermarks count unique readings', async t => {
  const f = await fixture(t);
  await seed(f, false);
  await f.listen();
  await f.call('observations', { observations: [probe(0, 'good'), probe(1, 'bad', epoch, 'typo')] }, { status: 404 });
  assert.deepEqual(await f.call('watermarks'), { watermarks: [] });
  const first = await f.call('observations', { observations: [...sampleBatch(), probe(0, 'good')] });
  assert.deepEqual({ accepted: first.accepted, duplicate: first.duplicate, late: first.late }, { accepted: 6, duplicate: 1, late: 0 });
  const repeated = await f.call('observations', { observations: sampleBatch() });
  assert.equal(repeated.frame, null);
  await f.call('observations', { observations: [probe(0, 'bad'), probe(3, 'good')] }, { status: 409 });
  const { watermarks } = await f.call('watermarks?source=edge');
  assert.equal(watermarks[0].received, 3);
  const page = await f.call('services/checkout/observations?source=edge&limit=2');
  assert.equal(page.next, 2);
  assert.equal(page.rows[0].route.service, service);
  const last = await f.call('services/checkout/observations?source=edge&after=2');
  assert.equal(last.rows[0].observation.sequence, 2);
  assert.equal(last.next, null);
});

test('late readings repair counter continuity without changing published history', async t => {
  const f = await fixture(t);
  await seed(f, false);
  await f.beacon.ingest([
    probe(0, 'good'), probe(2, 'good'),
    counter(0, 95, 90), counter(2, 15, 98),
  ]);
  const frozen = await f.beacon.refresh(service);
  assert.equal(frozen.windows[0].quality.gapCount, 1);
  assert.equal(frozen.windows[0].traffic.requests, '2');
  const result = await f.beacon.ingest([counter(1, 5, 94)]);
  assert.equal(result.late, 1);
  const repaired = await f.beacon.refresh(service);
  assert.equal(repaired.revision, 2);
  assert.equal(repaired.previous, frozen.fingerprint);
  assert.equal(repaired.windows[0].quality.wrapCount, 1);
  assert.equal(repaired.windows[0].traffic.requests, '22');
  assert.equal(repaired.windows[0].traffic.errors, '8');
  assert.deepEqual(f.beacon.state.budgets.require(service, 1), frozen);
  assert.equal((await f.beacon.refresh(service)).fingerprint, repaired.fingerprint);
});

test('new counter generations are anchors and decreasing unbounded readings report reset', async t => {
  const f = await fixture(t);
  await f.beacon.publishObjective(objective({ rules: [] }));
  await f.beacon.routeSource(source('proxy', { kind: 'counter' }));
  f.clock.advance(5 * minute);
  await f.beacon.ingest([
    counter(0, 100, 5), counter(1, 101, 5), counter(2, 1, 1),
    counter(0, 2, 0, epoch + 3 * minute, 'g2'),
    counter(1, 7, 0, epoch + 4 * minute, 'g2'),
  ]);
  const { windows } = await f.beacon.refresh(service);
  assert.equal(windows[0].quality.anchorCount, 2);
  assert.equal(windows[0].quality.resetCount, 1);
  assert.equal(windows[0].quality.mode, 'partial');
  assert.deepEqual(windows[0].traffic, { requests: '6', errors: '0' });
});

test('source reassignments use event time and reject retroactive ownership changes', async t => {
  const f = await fixture(t);
  await f.beacon.publishObjective(objective({ service: 'old', rules: [] }));
  await f.beacon.publishObjective(objective({ service: 'new', rules: [] }));
  await f.beacon.routeSource(source('edge', { service: 'old' }));
  f.clock.advance(4 * minute);
  await f.beacon.ingest([probe(2, 'good')]);
  await assert.rejects(f.beacon.routeSource(source('edge', { service: 'new', effectiveAt: epoch + 2 * minute })), /retroactively/);
  await f.beacon.routeSource(source('edge', { service: 'new', effectiveAt: epoch + 3 * minute }));
  await f.beacon.ingest([probe(3, 'bad'), probe(1, 'bad')]);
  const before = await f.beacon.refresh('old');
  const after = await f.beacon.refresh('new');
  assert.equal(before.windows[0].traffic.requests, '2');
  assert.equal(after.windows[0].traffic.requests, '1');
  assert.equal(before.windows[0].traffic.errors, '1');
  assert.equal(after.windows[0].traffic.errors, '1');
  await f.beacon.confirmIncident({ ...makeIncident(null), service: 'old' });
  await assert.rejects(f.beacon.reviseExclusion(makeExclusion({
    service: 'old', start: epoch + 3 * minute, end: epoch + 4 * minute, sources: ['edge'],
  })), /outside the incident/);
});

test('overlapping source-scoped exclusions deduct once and revocation restores the balance', async t => {
  const f = await fixture(t);
  await seed(f);
  await f.beacon.confirmIncident(makeIncident());
  await f.beacon.confirmIncident({ ...makeIncident(), id: 'overlap' });
  await f.beacon.publishObjective(objective({ service: 'other' }));
  await f.beacon.routeSource(source('foreign', { service: 'other' }));
  await assert.rejects(f.beacon.reviseExclusion(makeExclusion({ sources: ['foreign'] })), /outside the incident/);
  await f.beacon.reviseExclusion(makeExclusion({ sources: ['edge'] }));
  await f.beacon.reviseExclusion(makeExclusion({ incidentId: 'overlap', sources: ['edge'] }));
  const cut = await f.beacon.refresh(service);
  assert.equal(cut.windows[0].excluded.errors, '2');
  assert.equal(cut.windows[0].traffic.errors, '8');
  await f.beacon.reviseExclusion(makeExclusion({ revision: 2, sources: ['edge'], state: 'revoked' }));
  assert.equal((await f.beacon.refresh(service)).windows[0].excluded.errors, '2');
  await f.beacon.reviseExclusion(makeExclusion({ incidentId: 'overlap', revision: 2, sources: ['edge'], state: 'revoked' }));
  assert.equal((await f.beacon.refresh(service)).windows[0].excluded.errors, '0');
});

test('a batch commits confirmed exclusions for multiple services atomically', async t => {
  const f = await fixture(t);
  await seed(f);
  await f.beacon.publishObjective(objective({ service: 'other' }));
  await f.beacon.routeSource(source('foreign', { service: 'other' }));
  await f.beacon.confirmIncident(makeIncident());
  await f.beacon.confirmIncident({ service: 'other', id: 'partner-incident', confirmedBy: 'operator', fromAlert: null, note: 'Partner outage' });
  const head = f.beacon.status().seq;
  const result = await f.beacon.reviseExclusionBatch([
    makeExclusion(),
    makeExclusion({ service: 'other', incidentId: 'partner-incident', sources: ['foreign'] }),
  ]);
  assert.equal(result.count, 2);
  assert.equal(result.frames.length, 2);
  assert.deepEqual(result.frames, [head + 1, head + 2]);
  assert.equal(f.beacon.status().seq, head + 2);
  assert.deepEqual(result.revisions.map(row => row.service), [service, 'other']);
  assert.equal(f.beacon.state.policy.exclusions(service)[0].incidentId, 'edge-incident');
  assert.equal(f.beacon.state.policy.exclusions('other')[0].incidentId, 'partner-incident');
});

test('a batch with an unconfirmed incident leaves every service untouched', async t => {
  const f = await fixture(t);
  await seed(f);
  await f.beacon.publishObjective(objective({ service: 'other' }));
  await f.beacon.routeSource(source('foreign', { service: 'other' }));
  await f.beacon.confirmIncident(makeIncident());
  const head = f.beacon.status().seq;
  await assert.rejects(f.beacon.reviseExclusionBatch([
    makeExclusion(),
    makeExclusion({ service: 'other', incidentId: 'never-confirmed', sources: ['foreign'] }),
  ]), /has not been confirmed/);
  assert.equal(f.beacon.status().seq, head);
  assert.deepEqual(f.beacon.state.policy.exclusions(service), []);
  assert.deepEqual(f.beacon.state.policy.exclusions('other'), []);
});

test('a batch with a non-contiguous revision or an out-of-scope source rolls back entirely', async t => {
  const f = await fixture(t);
  await seed(f);
  await f.beacon.publishObjective(objective({ service: 'other' }));
  await f.beacon.routeSource(source('foreign', { service: 'other' }));
  await f.beacon.confirmIncident(makeIncident());
  await f.beacon.confirmIncident({ service: 'other', id: 'partner-incident', confirmedBy: 'operator', fromAlert: null, note: 'Partner outage' });
  const head = f.beacon.status().seq;
  await assert.rejects(f.beacon.reviseExclusionBatch([
    makeExclusion(),
    makeExclusion({ service: 'other', incidentId: 'partner-incident', revision: 2, sources: ['foreign'] }),
  ]), /contiguous revisions/);
  assert.equal(f.beacon.status().seq, head);
  assert.deepEqual(f.beacon.state.policy.exclusions(service), []);
  await assert.rejects(f.beacon.reviseExclusionBatch([
    makeExclusion(),
    makeExclusion({ service: 'other', incidentId: 'partner-incident', sources: ['edge'] }),
  ]), /outside the incident service/);
  assert.equal(f.beacon.status().seq, head);
  assert.deepEqual(f.beacon.state.policy.exclusions(service), []);
  assert.deepEqual(f.beacon.state.policy.exclusions('other'), []);
});

test('a batch validates contiguity across its own entries and rejects duplicate or gapped revisions', async t => {
  const f = await fixture(t);
  await seed(f);
  await f.beacon.confirmIncident(makeIncident());
  const head = f.beacon.status().seq;
  await assert.rejects(f.beacon.reviseExclusionBatch([
    makeExclusion({ revision: 2, state: 'revoked' }),
    makeExclusion({ revision: 1 }),
  ]), /contiguous revisions/);
  assert.equal(f.beacon.status().seq, head);
  const result = await f.beacon.reviseExclusionBatch([
    makeExclusion({ revision: 1 }),
    makeExclusion({ revision: 2, state: 'revoked' }),
  ]);
  assert.deepEqual(result.frames, [head + 1, head + 2]);
  const history = f.beacon.state.policy.exclusionHistory(service, 'edge-incident');
  assert.deepEqual(history.map(row => row.revision), [1, 2]);
  assert.deepEqual(history.map(row => row.state), ['active', 'revoked']);
  await assert.rejects(f.beacon.reviseExclusionBatch([
    makeExclusion({ revision: 3 }),
    makeExclusion({ revision: 3 }),
  ]), /exclusions contains duplicate/);
  assert.equal(f.beacon.status().seq, head + 2);
});

test('retrying a batch repeats durable revisions idempotently and appends only the missing ones', async t => {
  const f = await fixture(t);
  await seed(f);
  await f.beacon.publishObjective(objective({ service: 'other' }));
  await f.beacon.routeSource(source('foreign', { service: 'other' }));
  await f.beacon.confirmIncident(makeIncident());
  await f.beacon.confirmIncident({ service: 'other', id: 'partner-incident', confirmedBy: 'operator', fromAlert: null, note: 'Partner outage' });
  const first = await f.beacon.reviseExclusionBatch([
    makeExclusion(),
    makeExclusion({ service: 'other', incidentId: 'partner-incident', sources: ['foreign'] }),
  ]);
  const head = f.beacon.status().seq;
  const retry = await f.beacon.reviseExclusionBatch([
    makeExclusion(),
    makeExclusion({ service: 'other', incidentId: 'partner-incident', sources: ['foreign'] }),
  ]);
  assert.deepEqual(retry.frames, []);
  assert.equal(retry.count, 2);
  assert.equal(f.beacon.status().seq, head);
  const partial = await f.beacon.reviseExclusionBatch([
    makeExclusion(),
    makeExclusion({ service: 'other', incidentId: 'partner-incident', revision: 2, state: 'revoked', sources: ['foreign'] }),
  ]);
  assert.equal(partial.frames.length, 1);
  assert.equal(f.beacon.status().seq, head + 1);
  assert.equal(f.beacon.state.policy.exclusionHistory('other', 'partner-incident').length, 2);
  assert.equal(first.revisions[0].recordedAt, retry.revisions[0].recordedAt);
});

test('a conflicting repeated revision in a batch rejects the whole submission without writes', async t => {
  const f = await fixture(t);
  await seed(f);
  await f.beacon.confirmIncident(makeIncident());
  await f.beacon.reviseExclusion(makeExclusion());
  const head = f.beacon.status().seq;
  await assert.rejects(f.beacon.reviseExclusionBatch([
    makeExclusion({ reason: 'changed explanation' }),
  ]), /already has different scope/);
  assert.equal(f.beacon.status().seq, head);
});

test('published overlapping exclusions still union and old balances keep their bound evidence', async t => {
  const f = await fixture(t);
  await seed(f);
  await f.beacon.confirmIncident(makeIncident());
  await f.beacon.confirmIncident({ ...makeIncident(), id: 'overlap' });
  const before = await f.beacon.refresh(service);
  await f.beacon.reviseExclusionBatch([
    makeExclusion({ sources: ['edge'] }),
    makeExclusion({ incidentId: 'overlap', sources: ['edge'] }),
  ]);
  const cut = await f.beacon.refresh(service);
  assert.equal(cut.windows[0].excluded.errors, '2');
  assert.equal(cut.windows[0].traffic.errors, '8');
  const archived = f.beacon.state.budgets.require(service, before.revision);
  assert.equal(archived.windows[0].excluded.errors, '0');
  assert.equal(archived.evidence.serviceExclusionRevision, 0);
  assert.equal(cut.evidence.serviceExclusionRevision, f.beacon.status().seq - 1);
});

test('local calendar uses actual 23-hour and 25-hour days and a July midnight', () => {
  const cal = { kind: 'local-day', timeZone: 'America/New_York' };
  const spring = periodFor(cal, instant('2026-03-08T12:00:00Z'));
  const fallFirst = periodFor(cal, instant('2026-11-01T05:30:00Z'));
  const fallSecond = periodFor(cal, instant('2026-11-01T06:30:00Z'));
  assert.equal(spring.start, instant('2026-03-08T05:00:00Z'));
  assert.equal(spring.end - spring.start, hours(23));
  assert.deepEqual(fallFirst, fallSecond);
  assert.equal(fallFirst.end - fallFirst.start, hours(25));
  const midnight = periodFor(cal, instant('2026-07-02T04:00:00Z'));
  assert.equal(midnight.start, instant('2026-07-02T04:00:00Z'));
  assert.equal(midnight.end, instant('2026-07-03T04:00:00Z'));
  const month = periodFor({ ...cal, kind: 'local-month' }, instant('2026-11-15T00:00:00Z'));
  assert.equal(month.end - month.start, hours(30 * 24 + 1));
});

test('objective revision preserves earlier interpretation and starts its own budget accounting', async t => {
  const f = await fixture(t);
  await seed(f);
  const old = await f.beacon.refresh(service);
  await f.beacon.publishObjective(objective({ version: 2, effectiveAt: epoch + 4 * minute, target: 0.99 }));
  f.clock.advance(3 * minute);
  await f.beacon.ingest([probe(4, 'good'), counter(3, 16, 98, epoch + 4 * minute)]);
  const current = await f.beacon.refresh(service);
  assert.equal(old.balance.allowedPpm, 50_000);
  assert.equal(current.balance.allowedPpm, 10_000);
  assert.equal(current.windows[0].start, epoch + 4 * minute);
  assert.equal(current.windows[0].traffic.requests, '2');
  assert.equal(f.beacon.state.budgets.require(service, 1).objective.target, 0.95);
});
