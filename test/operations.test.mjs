import assert from 'node:assert/strict';
import test from 'node:test';
import { Webhook } from '../dist/alerts/delivery.js';
import { receiver } from '../scripts/receiver.mjs';
import { epoch, makeExclusion, makeIncident, minute, objective, probe, request, service, source } from '../scripts/scenario.mjs';
import { fixture, seed } from './support.mjs';

test('budget publication, notification, exemption and deployment decision share replayable evidence', async t => {
  const sink = await receiver();
  t.after(() => sink.close());
  const f = await fixture(t, { transport: new Webhook(sink.url, 2_000) });
  await seed(f);
  await f.listen();
  const frozen = await f.call('changes', request('first'));
  assert.equal(frozen.decision.result, 'frozen');
  assert.deepEqual(frozen.decision.reasons, ['budget-exhausted', 'gate-burn-exceeded', 'critical-alert-open']);
  const episode = frozen.decision.evidence.criticalEpisodes[0];
  const pending = (await f.call('notices')).pending[0].notice;
  assert.equal(pending.evidence.budgetFingerprint, frozen.decision.evidence.budgetFingerprint);
  assert.equal((await f.call('dispatch', {})).attempts[0].result, 'delivered');
  await f.call('incidents', makeIncident(episode));
  await f.call('incidents', { ...makeIncident(episode), id: 'relabel' }, { status: 409 });
  await f.call('exclusions', makeExclusion());
  const approved = await f.call('changes', request('second'));
  assert.equal(approved.decision.result, 'approved');
  assert.equal(approved.decision.evidence.balance.remainingMicros, '50000');
  assert.equal((await f.call('dispatch', {})).attempts[0].result, 'delivered');
  assert.deepEqual([...sink.accepted.values()].map(row => row.transition), ['opened', 'resolved']);
  assert.deepEqual(await f.call('changes', request('first')), frozen);
  await f.call('changes', request('first', { actor: 'other' }), { status: 409 });
  const old = await f.call('changes/first/replay');
  assert.deepEqual(old.decision, frozen);
  assert.equal(old.budget.freeze.fingerprint, frozen.decision.evidence.freezeFingerprint);
  const diff = await f.call('services/checkout/reconciliation?from=1');
  assert.deepEqual(diff.changes, ['exclusions']);
  assert.equal(diff.money.remainingMicros, '8900000');
  const audited = await f.call('services/checkout/window-audit?revision=2&window=budget&limit=4');
  assert.equal(audited.examined, 6);
  assert.equal(audited.next, 4);
  assert.equal(audited.rows.filter(row => row.incidents[0] === 'edge-incident').length, 2);
  assert.ok((await f.call('trace?service=checkout')).trace.some(row => row.kind === 'delivery.attempted'));
  await f.close();
  await f.open();
  assert.deepEqual(f.beacon.state.gate.get('second'), approved);
  assert.equal(f.beacon.state.alerts.outbox().length, 0);
});

test('missing windows cannot resolve an open alert or approve emergency changes', async t => {
  const f = await fixture(t);
  await seed(f);
  await f.beacon.refresh(service);
  f.clock.advance(30 * minute);
  const receipt = await f.beacon.issue(request('urgent', { kind: 'emergency' }));
  assert.equal(receipt.decision.result, 'frozen');
  assert.ok(receipt.decision.reasons.includes('critical-alert-open'));
  assert.ok(receipt.decision.reasons.includes('gate-window-incomplete'));
  const current = f.beacon.state.alerts.status(service)[0];
  assert.equal(current.evaluation.signal, 'unknown');
  assert.ok(current.episodeId);
  assert.equal(f.beacon.state.alerts.outbox().length, 1);
});

test('revisions within a tick do not count twice toward an opening streak', async t => {
  const f = await fixture(t);
  const contract = objective();
  contract.rules[0].openAfter = 2;
  await seed(f, true, contract);
  await f.beacon.refresh(service);
  await f.beacon.ingest([probe(20, 'bad', epoch + 2 * minute)]);
  await f.beacon.refresh(service);
  assert.equal(f.beacon.state.alerts.status(service)[0].openStreak, 1);
  assert.equal(f.beacon.state.alerts.outbox().length, 0);
  f.clock.advance(30_000);
  await f.beacon.refresh(service);
  assert.equal(f.beacon.state.alerts.status(service)[0].openStreak, 2);
  assert.equal(f.beacon.state.alerts.outbox().length, 1);
});

test('delivery survives failed HTTP status, reopens, retries and preserves transition order', async t => {
  const sink = await receiver(1);
  t.after(() => sink.close());
  const f = await fixture(t, { transport: new Webhook(sink.url, 2_000), retry: { initialMs: 1_000, maximumMs: 8_000 } });
  await seed(f);
  await f.beacon.refresh(service);
  await f.beacon.confirmIncident(makeIncident());
  await f.beacon.reviseExclusion(makeExclusion());
  await f.beacon.refresh(service);
  const first = (await f.beacon.dispatch(10))[0];
  assert.equal(first.status, 503);
  assert.equal(first.nextAt, f.clock.now() + 1_000);
  assert.deepEqual(await f.beacon.dispatch(10), []);
  await f.close();
  await f.open();
  f.clock.advance(1_000);
  const attempts = await Promise.all([f.beacon.dispatch(10), f.beacon.dispatch(10)]);
  assert.equal(attempts[0][0].attempt, 2);
  assert.equal(attempts[1][0].attempt, 1);
  assert.deepEqual(sink.calls.map(row => row.transition), ['opened', 'opened', 'resolved']);
  assert.equal(sink.calls[0].id, sink.calls[1].id);
  assert.equal(f.beacon.state.alerts.notice(first.noticeId).attempts.length, 2);
});

test('malformed HTTP inputs preserve journal head', async t => {
  const f = await fixture(t);
  await f.listen();
  await f.call('objectives', objective(), { method: 'PUT', status: 405 });
  await f.call('objectives', objective(), { type: 'text/plain', status: 415 });
  await f.call('objectives', { extra: 'x'.repeat(9_000) }, { status: 413 });
  await f.call('watermarks?source=edge&source=proxy', undefined, { status: 400 });
  await f.call('services/checkout/observations?start=2026-02-30T00%3A00%3A00Z', undefined, { status: 400 });
  await f.call('services/checkout/observations?unrecognized=1', undefined, { status: 400 });
  assert.equal(f.beacon.status().seq, 0);
});

test('exclusion batch endpoint commits across services and rejects any conflict atomically', async t => {
  const f = await fixture(t);
  await seed(f);
  await f.beacon.publishObjective(objective({ service: 'other' }));
  await f.beacon.routeSource(source('foreign', { service: 'other' }));
  await f.beacon.confirmIncident(makeIncident());
  await f.beacon.confirmIncident({ service: 'other', id: 'partner-incident', confirmedBy: 'operator', fromAlert: null, note: 'Partner outage' });
  await f.listen();
  const head = f.beacon.status().seq;
  const result = await f.call('exclusions/batch', { exclusions: [
    makeExclusion(),
    makeExclusion({ service: 'other', incidentId: 'partner-incident', sources: ['foreign'] }),
  ] });
  assert.equal(result.count, 2);
  assert.deepEqual(result.frames, [head + 1, head + 2]);
  assert.equal(result.revisions.length, 2);
  assert.equal(f.beacon.status().seq, head + 2);

  await f.call('exclusions/batch', { exclusions: [makeExclusion()] });
  assert.equal(f.beacon.status().seq, head + 2);

  await f.call('exclusions/batch', { exclusions: [] }, { status: 400 });
  await f.call('exclusions/batch', { exclusions: [makeExclusion()] }, { method: 'PUT', status: 405 });
  await f.call('exclusions/batch', { rows: [] }, { status: 400 });
  await f.call('exclusions/batch', { exclusions: [
    makeExclusion({ revision: 2, state: 'revoked' }),
    makeExclusion({ service: 'other', incidentId: 'partner-incident', revision: 2, state: 'revoked', sources: ['foreign'] }),
  ] });
  assert.equal(f.beacon.status().seq, head + 4);

  await f.call('exclusions/batch', { exclusions: [
    makeExclusion({ revision: 3, reason: 'still valid' }),
    makeExclusion({ service: 'other', incidentId: 'partner-incident', revision: 3, sources: ['edge'] }),
  ] }, { status: 409 });
  assert.equal(f.beacon.status().seq, head + 4);
  assert.deepEqual((await f.call('services/checkout/incidents/edge-incident/exclusions')).revisions.map(row => row.revision), [1, 2]);
  assert.deepEqual((await f.call('services/other/incidents/partner-incident/exclusions')).revisions.map(row => row.revision), [1, 2]);

  await f.close();
  await f.open();
  assert.equal(f.beacon.status().seq, head + 4);
  assert.equal(f.beacon.state.policy.exclusions(service).length, 1);
  assert.equal(f.beacon.state.policy.exclusions('other').length, 1);
});
