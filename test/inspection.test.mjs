import assert from 'node:assert/strict';
import { appendFile, readFile, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import test from 'node:test';
import { ingestFile } from '../dist/ingest/file.js';
import { restoreJournal, snapshotJournal } from '../dist/journal/archive.js';
import { replay } from '../dist/runtime/replay.js';
import { counter, epoch, makeExclusion, makeIncident, minute, objective, probe, request, service } from '../scripts/scenario.mjs';
import { fixture, seed } from './support.mjs';

test('snapshot and restore preserve linked receipts and enforce selected prefix', async t => {
  const f = await fixture(t);
  await seed(f);
  const issued = await f.beacon.issue(request('retained'));
  const head = f.beacon.status();
  const archive = join(f.dir, 'archive.jsonl');
  const restored = join(f.dir, 'restored.jsonl');
  const shorter = join(f.dir, 'short.jsonl');
  const backup = await snapshotJournal(f.journal, archive, issued.entry);
  assert.equal(backup.head.digest, head.digest);
  assert.deepEqual(await restoreJournal(archive, restored), backup);
  assert.deepEqual(await readFile(restored), await readFile(archive));
  const data = await replay(restored, { after: 0, limit: 0 });
  assert.deepEqual(data.projection.gate.get('retained'), issued);
  await assert.rejects(restoreJournal(archive, restored), /new journal destination/);
  await snapshotJournal(f.journal, shorter, issued.entry - 1);
  const incomplete = await replay(shorter, { after: 0, limit: 0 });
  assert.throws(() => incomplete.projection.gate.get('retained'), /does not exist/);
  await appendFile(archive, '{"v":1');
  await assert.rejects(restoreJournal(archive, join(f.dir, 'new.jsonl')), /unterminated tail/);
});

test('NDJSON import resumes at the idempotent batch boundary after a malformed line', async t => {
  const f = await fixture(t);
  await seed(f, false);
  const path = join(f.dir, 'observations.jsonl');
  const lines = [probe(0, 'good'), probe(1, 'bad'), probe(2, 'good')].map(row => JSON.stringify(row));
  await writeFile(path, lines.slice(0, 2).join('\n') + '\nbroken');
  await assert.rejects(ingestFile(f.beacon, path, 2), /file line 3/);
  assert.equal(f.beacon.state.ingest.count(service), 2);
  await writeFile(path, lines.join('\n'));
  const stats = await ingestFile(f.beacon, path, 2);
  assert.deepEqual({ ...stats, lastFrame: null }, {
    read: 3, accepted: 1, duplicate: 2, late: 0, batches: 2, lastFrame: null,
  });
  assert.equal(f.beacon.state.ingest.count(service), 3);
});

test('source activity reports late arrivals and budget continuity is archived by revision', async t => {
  const f = await fixture(t);
  await seed(f, false);
  await f.listen();
  await f.beacon.ingest([probe(0, 'good'), counter(0, 95, 90), counter(2, 15, 98)]);
  const initial = await f.beacon.refresh(service);
  await f.beacon.ingest([counter(1, 5, 94)]);
  const status = await f.call('services/checkout/status');
  assert.deepEqual(status.staleBecause, ['observations']);
  const { generations, assignments } = await f.call('sources/proxy/activity');
  assert.equal(generations[0].outOfOrderArrivals, 1);
  assert.equal(assignments[0].readings, 3);
  const old = await f.call('services/checkout/window-audit?revision=1&window=budget');
  const proxy = old.continuity.rows.find(row => row.source === 'proxy');
  assert.equal(old.budgetFingerprint, initial.fingerprint);
  assert.equal(proxy.availability, 'absent');
  assert.equal(proxy.lastGaps[0].cause, 'counter-gap');
  const published = await f.call('services/checkout/budget', {});
  assert.equal(published.windows[0].quality.gapCount, 0);
  assert.deepEqual((await f.call('services/checkout/status')).staleBecause, []);
});

test('batch publication, historical preview and frame details preserve a verifiable boundary', async t => {
  const f = await fixture(t);
  await seed(f);
  await f.beacon.publishObjective(objective({ service: 'scheduled', effectiveAt: epoch + 5 * minute }));
  await f.listen();
  const before = await f.call('status');
  const preview = await f.call('services/checkout/preview?asOf=' + f.clock.now());
  assert.equal(preview.stored, false);
  assert.equal(preview.projection.balance.remainingMicros, '-8850000');
  const batch = await f.call('evaluations', { services: [service, 'scheduled'] });
  assert.equal(batch.evaluated.length, 1);
  assert.equal(batch.skipped[0].code, 'not_found');
  const latest = await f.call('status');
  assert.equal(latest.journal.seq, before.journal.seq + 1);
  const detail = await f.call('trace/' + latest.journal.seq);
  assert.equal(detail.links.fingerprint, batch.evaluated[0].fingerprint);
  assert.equal(detail.links.recalculationPrefix, before.journal.seq);
  const points = await f.call('trace/' + detail.links.observationEntry);
  assert.equal(points.points, 6);
  assert.equal(points.streams.length, 2);
});

test('incident impact reports uniquely excused traffic and gate proof preserves the original exclusion', async t => {
  const f = await fixture(t);
  await seed(f);
  await f.beacon.confirmIncident(makeIncident());
  await f.beacon.confirmIncident({ ...makeIncident(), id: 'overlap' });
  await f.beacon.reviseExclusion(makeExclusion());
  await f.beacon.reviseExclusion(makeExclusion({ incidentId: 'overlap', sources: ['edge'] }));
  await f.listen();
  const issued = await f.call('changes', request('proved'));
  const impact = await f.call('services/checkout/incidents/edge-incident/impact');
  assert.equal(impact.total.covered.errors, '10');
  assert.equal(impact.total.shared.errors, '2');
  assert.equal(impact.total.unique.errors, '8');
  await f.beacon.reviseExclusion(makeExclusion({ revision: 2, state: 'revoked' }));
  await f.beacon.refresh(service);
  const proof = await f.call('changes/proved/proof');
  assert.equal(proof.evidence.budget, issued.decision.evidence.budgetFingerprint);
  assert.equal(proof.exclusions.find(row => row.incidentId === 'edge-incident').revision, 1);
});
