import assert from 'node:assert/strict';
import { access, readFile, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import test from 'node:test';
import { Webhook } from '../dist/alerts/delivery.js';
import { hash } from '../dist/core/identity.js';
import { exportExchange, importExchange } from '../dist/journal/v1-exchange.js';
import { exportExchangeV2, importExchangeV2, readExchangeV2 } from '../dist/journal/v2-exchange.js';
import { replay } from '../dist/runtime/replay.js';
import { Beacon } from '../dist/runtime/beacon.js';
import { receiver } from '../scripts/receiver.mjs';
import {
  makeExclusion, makeIncident, request, sampleBatch, service,
} from '../scripts/scenario.mjs';
import { fixture, seed } from './support.mjs';

const retry = { initialMs: 1_000, maximumMs: 8_000 };

function noticeId(episodeId, transition) {
  return hash('budgetbeacon/alert-notice/v1', { episode: episodeId, transition });
}

function allAttempts(projection) {
  const rows = [];
  for (const episode of projection.alerts.episodesFor(service, 100)) {
    for (const transition of ['opened', 'resolved']) {
      rows.push(...projection.alerts.notice(noticeId(episode.id, transition)).attempts);
    }
  }
  return rows;
}

async function buildHandoffJournal(f, sink) {
  await seed(f);
  await f.beacon.refresh(service);
  const frozen = await f.beacon.issue(request('frozen-change'));
  await f.beacon.dispatch(10);
  const episode = f.beacon.state.alerts.status(service)[0].episodeId;
  await f.beacon.confirmIncident(makeIncident(episode));
  await f.beacon.reviseExclusion(makeExclusion());
  await f.beacon.refresh(service);
  const approved = await f.beacon.issue(request('approved-change'));
  await f.beacon.dispatch(10);
  assert.deepEqual([...sink.accepted.values()].map(n => n.transition), ['opened', 'resolved']);
  return { frozen, approved, episode };
}

test('v2 exchange round trips delivery and gate state and reproduces the journal head', async t => {
  const sink = await receiver();
  t.after(() => sink.close());
  const f = await fixture(t, { transport: new Webhook(sink.url, 2_000), retry });
  const { frozen, approved } = await buildHandoffJournal(f, sink);
  const sourceHead = f.beacon.status();

  const handoff = join(f.dir, 'handoff.v2.json');
  const exported = await exportExchangeV2(f.journal, handoff);
  assert.deepEqual(exported, { entries: sourceHead.seq, deliveries: 2, changes: 2 });
  const doc = JSON.parse(await readFile(handoff, 'utf8'));
  assert.equal(doc.version, 2);
  assert.ok(doc.records.some(row => row.event?.kind === 'delivery.attempted'));
  assert.ok(doc.records.some(row => row.event?.kind === 'change.issued'));
  assert.ok(doc.records.some(row => 'checkpoint' in row));

  const restored = join(f.dir, 'restored.jsonl');
  const summary = await importExchangeV2(handoff, restored);
  assert.equal(summary.checkpoints, 2);
  assert.equal(summary.deliveries, 2);
  assert.equal(summary.changes, 2);

  const src = await replay(f.journal, { after: 0, limit: 0 });
  const dst = await replay(restored, { after: 0, limit: 0 });
  assert.equal(dst.journal.head.seq, src.journal.head.seq);
  assert.equal(dst.journal.head.digest, src.journal.head.digest);

  // Close the fixture beacon before opening a writer on the restored journal.
  await f.close();
  const beacon = await Beacon.open({ journal: restored, clock: f.clock });
  t.after(() => beacon.close());
  assert.deepEqual(beacon.state.gate.get('frozen-change').decision, frozen.decision);
  assert.deepEqual(beacon.state.gate.get('approved-change').decision, approved.decision);
  // Confirmed notices are not re-queued on the destination...
  assert.deepEqual(beacon.state.alerts.outbox(), []);
  // ...but their delivery receipts are preserved with the delivered outcome.
  const receipts = allAttempts(beacon.state);
  assert.equal(receipts.length, 2);
  assert.ok(receipts.every(row => row.result === 'delivered'));
  assert.deepEqual(allAttempts(beacon.state), allAttempts(src.projection));
});

test('a fully delivered notice is absent from the restored outbox and is not sent again', async t => {
  const sink = await receiver();
  t.after(() => sink.close());
  const f = await fixture(t, { transport: new Webhook(sink.url, 2_000), retry });
  await buildHandoffJournal(f, sink);
  const handoff = join(f.dir, 'handoff.v2.json');
  await exportExchangeV2(f.journal, handoff);
  const restored = join(f.dir, 'restored.jsonl');
  await importExchangeV2(handoff, restored);

  const before = sink.calls.length;
  await f.close();
  const beacon = await Beacon.open({
    journal: restored,
    clock: f.clock,
    transport: new Webhook(sink.url, 2_000),
    retry,
  });
  t.after(() => beacon.close());
  assert.deepEqual(await beacon.dispatch(10), []);
  assert.equal(sink.calls.length, before, 'no redelivery of confirmed notifications');
});

test('an undelivered backlog notice keeps its attempt count and continues delivery', async t => {
  const rejecting = await receiver(1);
  t.after(() => rejecting.close());
  const f = await fixture(t, { transport: new Webhook(rejecting.url, 2_000), retry });
  await seed(f);
  await f.beacon.refresh(service);
  const failed = (await f.beacon.dispatch(10))[0];
  assert.equal(failed.result, 'retry');
  assert.equal(failed.attempt, 1);
  const pendingId = failed.noticeId;
  const handoff = join(f.dir, 'handoff.v2.json');
  await exportExchangeV2(f.journal, handoff);
  const restored = join(f.dir, 'restored.jsonl');
  await importExchangeV2(handoff, restored);

  // A healthy receiver takes over on the destination side.
  const healthy = await receiver();
  t.after(() => healthy.close());
  await f.close();
  const beacon = await Beacon.open({
    journal: restored,
    clock: f.clock,
    transport: new Webhook(healthy.url, 2_000),
    retry,
  });
  t.after(() => beacon.close());
  const outbox = beacon.state.alerts.outbox();
  assert.equal(outbox.length, 1);
  assert.equal(outbox[0].notice.id, pendingId);
  assert.equal(outbox[0].attempts, 1, 'the handoff preserves the retry attempt count');

  f.clock.advance(1_000);
  const continued = await beacon.dispatch(10);
  assert.equal(continued[0].noticeId, pendingId);
  assert.equal(continued[0].attempt, 2, 'delivery continues instead of restarting at attempt one');
  assert.equal(continued[0].result, 'delivered');
  assert.deepEqual(beacon.state.alerts.outbox(), []);
});

test('retried change requests on the destination return the original receipt', async t => {
  const sink = await receiver();
  t.after(() => sink.close());
  const f = await fixture(t, { transport: new Webhook(sink.url, 2_000), retry });
  const { frozen } = await buildHandoffJournal(f, sink);
  const handoff = join(f.dir, 'handoff.v2.json');
  await exportExchangeV2(f.journal, handoff);
  const restored = join(f.dir, 'restored.jsonl');
  await importExchangeV2(handoff, restored);

  await f.close();
  const beacon = await Beacon.open({ journal: restored, clock: f.clock });
  t.after(() => beacon.close());
  const again = await beacon.issue(request('frozen-change'));
  assert.deepEqual(again.decision, frozen.decision);
  assert.equal(beacon.state.gate.list(service, 0, 10).length, 2);
});

test('an inconsistent delivery reference rejects the whole handoff without a partial journal', async t => {
  const sink = await receiver();
  t.after(() => sink.close());
  const f = await fixture(t, { transport: new Webhook(sink.url, 2_000), retry });
  await buildHandoffJournal(f, sink);
  const handoff = join(f.dir, 'handoff.v2.json');
  await exportExchangeV2(f.journal, handoff);

  const doc = JSON.parse(await readFile(handoff, 'utf8'));
  const index = doc.records.findIndex(row => row.event?.kind === 'delivery.attempted');
  doc.records[index].event.data.noticeId = 'a'.repeat(64);
  const tampered = join(f.dir, 'tampered.json');
  await writeFile(tampered, JSON.stringify(doc));
  const partial = join(f.dir, 'partial.jsonl');

  await assert.rejects(async () => readExchangeV2(doc), /receipt does not extend outbox/);
  await assert.rejects(async () => importExchangeV2(tampered, partial), /receipt does not extend outbox/);
  await assert.rejects(async () => access(partial), { code: 'ENOENT' }, 'no partial destination is published');
});

test('a change receipt whose budget evidence changed rejects the handoff', async t => {
  const sink = await receiver();
  t.after(() => sink.close());
  const f = await fixture(t, { transport: new Webhook(sink.url, 2_000), retry });
  await buildHandoffJournal(f, sink);
  const handoff = join(f.dir, 'handoff.v2.json');
  await exportExchangeV2(f.journal, handoff);

  const doc = JSON.parse(await readFile(handoff, 'utf8'));
  const index = doc.records.findIndex(row => row.event?.kind === 'change.issued');
  doc.records[index].event.data.evidence.budgetFingerprint = 'b'.repeat(64);
  await assert.rejects(async () => readExchangeV2(doc), /change decision does not match/);
});

test('v2 explains balances with checkpoints and keeps the historical balance interpretation', async t => {
  const sink = await receiver();
  t.after(() => sink.close());
  const f = await fixture(t, { transport: new Webhook(sink.url, 2_000), retry });
  await buildHandoffJournal(f, sink);
  const handoff = join(f.dir, 'handoff.v2.json');
  await exportExchangeV2(f.journal, handoff);
  const doc = JSON.parse(await readFile(handoff, 'utf8'));
  assert.ok(doc.records.every(row => row.event?.kind !== 'budget.published'));
  assert.ok(doc.records.some(row => 'checkpoint' in row));

  const restored = join(f.dir, 'restored.jsonl');
  await importExchangeV2(handoff, restored);
  const { projection } = await replay(restored, { after: 0, limit: 0 });
  assert.equal(projection.budgets.require(service, 1).balance.remainingMicros, '-8850000');
  assert.equal(projection.budgets.require(service, 2).balance.remainingMicros, '50000');
});

test('v1 measurement import/export remains supported and never carries handoff state', async t => {
  const f = await fixture(t);
  await seed(f);
  await f.beacon.refresh(service);
  const v1 = join(f.dir, 'measurement.v1.json');
  await exportExchange(f.journal, v1);
  const doc = JSON.parse(await readFile(v1, 'utf8'));
  assert.equal(doc.version, 1);
  assert.ok(doc.records.every(row => !row.event || !['delivery.attempted', 'change.issued'].includes(row.event.kind)));

  const destination = join(f.dir, 'from-v1.jsonl');
  const summary = await importExchange(v1, destination);
  assert.equal(summary.checkpoints, 1);
});

test('v2 import requires a fresh destination and rejects a non-v2 envelope', async t => {
  const sink = await receiver();
  t.after(() => sink.close());
  const f = await fixture(t, { transport: new Webhook(sink.url, 2_000), retry });
  await buildHandoffJournal(f, sink);
  const handoff = join(f.dir, 'handoff.v2.json');
  await exportExchangeV2(f.journal, handoff);
  const restored = join(f.dir, 'restored.jsonl');
  await importExchangeV2(handoff, restored);
  await assert.rejects(async () => importExchangeV2(handoff, restored), /new journal destination/);

  const doc = JSON.parse(await readFile(handoff, 'utf8'));
  // The version gate fires before any record content is inspected.
  await assert.rejects(async () => readExchangeV2({ ...doc, version: 1 }), /unsupported exchange format/);
  await assert.rejects(async () => readExchangeV2({ ...doc, format: 'budgetbeacon.other' }), /unsupported exchange format/);
});
