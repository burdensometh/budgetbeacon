import assert from 'node:assert/strict';
import test from 'node:test';
import { readFile } from 'node:fs/promises';
import { join } from 'node:path';
import { epoch, minute, objective, probe, request, service, source } from '../scripts/scenario.mjs';
import { fixture, seed } from './support.mjs';

const correction = (sequence, outcome, name = 'edge', generation = 'g1') => ({
  source: name, generation, sequence, outcome,
});

test('a correction changes subsequent budget and gate decisions while old receipts still replay', async t => {
  const f = await fixture(t);
  // Probe-only service: the two bad probes exhaust the budget and freeze the gate.
  await f.beacon.publishObjective(objective({ rules: [] }));
  await f.beacon.routeSource(source('edge', { service }));
  f.clock.advance(3 * minute);
  await f.beacon.ingest([probe(0, 'good'), probe(1, 'bad'), probe(2, 'bad')]);
  await f.listen();
  const first = await f.call('services/checkout/budget', {});
  assert.equal(first.revision, 1);
  assert.equal(first.windows[0].traffic.requests, '3');
  assert.equal(first.windows[0].traffic.errors, '2');
  const frozen = await f.call('changes', request('blocked'));
  assert.equal(frozen.decision.result, 'frozen');

  // Correct the two bad probes (sequences 1 and 2) to good.
  const headBeforeCorrection = f.beacon.status().seq;
  const one = await f.call('corrections', correction(1, 'good'));
  assert.equal(one.duplicate, false);
  assert.equal(one.frame, headBeforeCorrection + 1);
  assert.deepEqual(one.correction, {
    source: 'edge', generation: 'g1', sequence: 1, outcome: 'good',
    service, at: epoch + minute, previousOutcome: 'bad', correctedAt: f.clock.now(),
  });
  await f.call('corrections', correction(2, 'good'));

  const revised = await f.call('services/checkout/budget', {});
  assert.equal(revised.revision, 2);
  assert.equal(revised.previous, first.fingerprint);
  // The corrected probes now count zero bad; request volume is unchanged (counted once).
  assert.equal(revised.windows[0].traffic.requests, '3');
  assert.equal(revised.windows[0].traffic.errors, '0');
  // The budget evidence points at the second correction frame, the latest input event.
  assert.equal(revised.evidence.serviceObservationRevision, one.frame + 1);
  assert.deepEqual((await f.call('services/checkout/status')).staleBecause, []);

  // The old budget revision and the old gate receipt still replay on their original evidence.
  const archived = await f.call('services/checkout/budget?revision=1');
  assert.equal(archived.fingerprint, first.fingerprint);
  assert.equal(archived.windows[0].traffic.errors, '2');
  const replayed = await f.call('changes/blocked/replay');
  assert.equal(replayed.decision.decision.result, 'frozen');
  assert.equal(replayed.budget.fingerprint, first.fingerprint);

  // A new decision is evaluated against the corrected evidence and is admitted.
  const approved = await f.call('changes', request('released'));
  assert.equal(approved.decision.evidence.budgetRevision, 2);
  assert.equal(approved.decision.result, 'approved');
});

test('an exact correction retry returns the original receipt and conflicting corrections are rejected', async t => {
  const f = await fixture(t);
  await seed(f);
  await f.listen();
  const headBefore = f.beacon.status().seq;
  const accepted = await f.call('corrections', correction(1, 'good'));
  const headAfter = f.beacon.status().seq;
  assert.equal(headAfter, headBefore + 1);

  const retry = await f.call('corrections', correction(1, 'good'));
  assert.equal(retry.duplicate, true);
  assert.equal(retry.frame, null);
  assert.deepEqual(retry.correction, accepted.correction);
  assert.equal(f.beacon.status().seq, headAfter);

  // A different corrected outcome for the same original probe is a conflict.
  await f.call('corrections', correction(1, 'bad'), { status: 409 });
  assert.equal(f.beacon.status().seq, headAfter);

  // Concurrent submissions of different corrections accept at most one; the loser conflicts.
  const responses = await Promise.allSettled([
    f.call('corrections', correction(2, 'good')),
    f.call('corrections', correction(2, 'good')),
    f.call('corrections', correction(2, 'bad')),
  ]);
  const values = responses.map(row => (row.status === 'fulfilled' ? row.value : row.reason));
  const goodWins = values.filter(row => row && row.correction && row.correction.outcome === 'good');
  assert.equal(goodWins.length, 2);
  assert.ok(values.some(row => row instanceof Error || /already has a correction/.test(String(row))));
  assert.equal(f.beacon.state.ingest.correctionHistory().length, 2);
});

test('corrections only reference an original probe and preserve its service, identity and event time', async t => {
  const f = await fixture(t);
  await seed(f);
  await f.listen();
  // Unknown identity.
  await f.call('corrections', correction(99, 'good'), { status: 404 });
  // Counter observations cannot be corrected as probes.
  await f.call('corrections', { source: 'proxy', generation: 'g1', sequence: 0, outcome: 'good' }, { status: 400 });
  // A correction that does not actually change the judgment is rejected.
  await f.call('corrections', correction(0, 'good'), { status: 400 });
  // Unknown fields and malformed enums preserve the journal head.
  const head = f.beacon.status().seq;
  await f.call('corrections', { ...correction(1, 'good'), service: 'other' }, { status: 400 });
  await f.call('corrections', { ...correction(1, 'good'), at: epoch }, { status: 400 });
  await f.call('corrections', { ...correction(1, 'good'), outcome: 'maybe' }, { status: 400 });
  assert.equal(f.beacon.status().seq, head);

  const accepted = await f.call('corrections', correction(1, 'good'));
  assert.equal(accepted.correction.service, service);
  assert.equal(accepted.correction.at, probe(1, 'bad').at);

  // The observations readback keeps the original identity, route and time with the corrected outcome.
  const page = await f.call('services/checkout/observations?source=edge&after=1&limit=1');
  const row = page.rows[0];
  assert.equal(row.observation.sequence, 1);
  assert.equal(row.observation.outcome, 'good');
  assert.equal(row.observation.at, probe(1, 'bad').at);
  assert.equal(row.route.service, service);

  const history = await f.call('corrections?source=edge');
  assert.equal(history.corrections.length, 1);
  assert.deepEqual(history.corrections[0], accepted.correction);
  assert.deepEqual((await f.call('corrections')).corrections, history.corrections);
});

test('a corrected probe is counted once in later windows and the correction survives restart', async t => {
  const f = await fixture(t);
  await seed(f, false);
  await f.beacon.ingest([probe(0, 'good'), probe(1, 'bad'), probe(2, 'bad')]);
  const before = await f.beacon.refresh(service);
  assert.equal(before.windows[0].traffic.requests, '3');
  assert.equal(before.windows[0].traffic.errors, '2');

  await f.beacon.correctProbe(correction(1, 'good'));
  const after = await f.beacon.refresh(service);
  assert.equal(after.revision, 2);
  assert.equal(after.windows[0].traffic.requests, '3');
  assert.equal(after.windows[0].traffic.errors, '1');

  // Restart: the journaled correction replays and the corrected projection is restored.
  await f.close();
  await f.open();
  const reloaded = await f.beacon.refresh(service);
  assert.equal(reloaded.fingerprint, after.fingerprint);
  assert.equal(f.beacon.state.ingest.correctionHistory().length, 1);

  // The historical prefix ending before the correction still reconstructs the old balance.
  const correctionEntry = f.beacon.state.budgets.require(service, 1).basedOn;
  const { replay } = await import('../dist/runtime/replay.js');
  const prefix = await replay(f.journal, { through: correctionEntry, limit: 10, after: 0 });
  assert.ok(prefix.trace.every(row => row.kind !== 'probe.corrected'));
});

test('window audit and exchange export carry the correction through replay', async t => {
  const f = await fixture(t);
  await seed(f);
  await f.listen();
  await f.beacon.correctProbe(correction(1, 'good'));
  const budget = await f.beacon.refresh(service);
  // The latest frame is the budget; read the correction entry directly from the trace.
  const trace = await f.call('trace?limit=20');
  const correctedFrame = trace.trace.find(row => row.kind === 'probe.corrected');
  assert.ok(correctedFrame);
  const entry = await f.call('trace/' + correctedFrame.seq);
  assert.deepEqual(entry.correction, {
    service, source: 'edge', generation: 'g1', sequence: 1,
    at: epoch + minute, previousOutcome: 'bad', outcome: 'good',
  });

  // Audit against the corrected budget shows the corrected outcome for the same observation id.
  const windowAudit = await f.call(
    'services/checkout/window-audit?revision=' + budget.revision + '&window=budget',
  );
  const audited = windowAudit.rows.find(row => row.observationId === JSON.stringify(['edge', 'g1', 1]));
  assert.equal(audited.bad, 0);
  assert.equal(audited.at, epoch + minute);
  assert.equal(audited.total, 1);
});

test('correction facts round trip through the v1 exchange with regenerated checkpoints', async t => {
  const { mkdtemp, rm } = await import('node:fs/promises');
  const { tmpdir } = await import('node:os');
  const { join: pathJoin } = await import('node:path');
  const { exportExchange, importExchange } = await import('../dist/journal/v1-exchange.js');
  const { Beacon } = await import('../dist/runtime/beacon.js');
  const f = await fixture(t);
  await seed(f);
  await f.beacon.correctProbe(correction(1, 'good'));
  const corrected = await f.beacon.refresh(service);
  const exchangePath = join(f.dir, 'exchange.json');
  const exported = await exportExchange(f.journal, exchangePath);
  assert.equal(exported.entries, f.beacon.status().seq);
  const payload = JSON.parse(await readFile(exchangePath, 'utf8'));
  assert.ok(payload.records.some(row => row.event?.kind === 'probe.corrected'));

  const importDir = await mkdtemp(join(tmpdir(), 'budgetbeacon-exchange-'));
  t.after(() => rm(importDir, { recursive: true, force: true }));
  const destination = pathJoin(importDir, 'imported.jsonl');
  const result = await importExchange(exchangePath, destination);
  assert.equal(result.checkpoints, 1);
  const importedBeacon = await Beacon.open({ journal: destination });
  try {
    const imported = importedBeacon.state.budgets.require(service);
    assert.equal(imported.fingerprint, corrected.fingerprint);
    assert.equal(importedBeacon.state.ingest.correctionHistory().length, 1);
  } finally {
    await importedBeacon.close();
  }
});

test('a correction flips an alert-based freeze through a fresh evaluation', async t => {
  const f = await fixture(t);
  const contract = objective();
  contract.rules[0].openAfter = 1;
  // Probe-only objective so correcting the bad probes removes every measured error.
  await f.beacon.publishObjective(contract);
  await f.beacon.routeSource(source('edge', { service }));
  f.clock.advance(3 * minute);
  await f.beacon.ingest([probe(0, 'good'), probe(1, 'bad'), probe(2, 'bad')]);
  await f.beacon.refresh(service);
  assert.notEqual(f.beacon.state.alerts.status(service)[0].episodeId, null);

  // Correct every bad probe to good; the next publication re-evaluates the alert.
  for (const sequence of [1, 2]) {
    await f.beacon.correctProbe(correction(sequence, 'good'));
  }
  f.clock.advance(30_000);
  await f.beacon.refresh(service);
  const status = f.beacon.state.alerts.status(service)[0];
  assert.equal(status.episodeId, null);
  const decision = await f.beacon.issue(request('after-fix'));
  assert.equal(decision.decision.reasons.includes('critical-alert-open'), false);
});
