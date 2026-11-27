import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { appendFile, readFile, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import { Webhook } from '../dist/alerts/delivery.js';
import { releaseStaleLock } from '../dist/journal/lock.js';
import { exportExchange, importExchange } from '../dist/journal/v1-exchange.js';
import { Beacon } from '../dist/runtime/beacon.js';
import { replay } from '../dist/runtime/replay.js';
import { receiver } from '../scripts/receiver.mjs';
import { makeExclusion, request, service } from '../scripts/scenario.mjs';
import { fixture, seed } from './support.mjs';

const worker = fileURLToPath(new URL('child-fault.mjs', import.meta.url));
const sampleJournal = fileURLToPath(new URL('../samples/checkout.v1.jsonl', import.meta.url));
const sampleExchange = fileURLToPath(new URL('../samples/checkout.v1.exchange.json', import.meta.url));

async function crash(path, point, url = '') {
  const child = spawn(process.execPath, [worker, path, point, url], { stdio: ['ignore', 'pipe', 'pipe'] });
  let stderr = '';
  child.stderr.setEncoding('utf8').on('data', chunk => { stderr += chunk; });
  child.stdout.resume();
  const result = await new Promise((resolve, reject) => {
    child.once('error', reject);
    child.once('close', (code, signal) => resolve({ code, signal }));
  });
  assert.deepEqual(result, { code: null, signal: 'SIGKILL' }, stderr);
  await assert.rejects(Beacon.open({ journal: path }), /writer lock exists/);
  assert.equal(await releaseStaleLock(path + '.lock'), true);
}

test('journal rejects concurrent writers and auto-recovers only an unterminated final record', async t => {
  const f = await fixture(t);
  await seed(f);
  await f.beacon.refresh(service);
  const before = f.beacon.status();
  await assert.rejects(Beacon.open({ journal: f.journal }), /writer lock exists/);
  await assert.rejects(releaseStaleLock(f.journal + '.lock'), /still alive/);
  await f.close();
  const trailing = '{"v":1,';
  await appendFile(f.journal, trailing);
  assert.equal((await replay(f.journal, { after: 0, limit: 10 })).journal.tornBytes, trailing.length);
  await f.open();
  assert.equal(f.beacon.status().recoveredBytes, trailing.length);
  assert.equal(f.beacon.status().digest, before.digest);
  await f.close();
  await appendFile(f.journal, 'corrupt\n');
  await assert.rejects(f.open(), /entry 6:/);
  assert.ok((await readFile(f.journal, 'utf8')).endsWith('corrupt\n'));
});

test('a modified complete frame with a stale checksum is rejected', async t => {
  const f = await fixture(t);
  await seed(f);
  await f.close();
  const changed = (await readFile(f.journal, 'utf8')).replace('"target":0.95', '"target":0.9');
  await writeFile(f.journal, changed);
  await assert.rejects(f.open(), /checksum/);
});

test('SIGKILL before budget publication leaves no balance or notification', async t => {
  const f = await fixture(t);
  await seed(f);
  const seq = f.beacon.status().seq;
  await f.close();
  await crash(f.journal, 'budget.beforePublish');
  await f.open();
  assert.equal(f.beacon.status().seq, seq);
  assert.equal(f.beacon.state.budgets.latest(service), undefined);
  assert.deepEqual(f.beacon.state.alerts.outbox(), []);
  const balance = await f.beacon.refresh(service);
  assert.equal(balance.revision, 1);
  assert.equal(f.beacon.state.alerts.outbox().length, 1);
});

test('SIGKILL before gate issuance allows retry with the durable budget and one receipt', async t => {
  const f = await fixture(t);
  await seed(f);
  await f.close();
  await crash(f.journal, 'gate.beforeIssue');
  await f.open();
  const balance = f.beacon.state.budgets.latest(service);
  assert.ok(balance);
  assert.throws(() => f.beacon.state.gate.get('interrupted'), /does not exist/);
  const [first, again] = await Promise.all([
    f.beacon.issue(request('interrupted')),
    f.beacon.issue(request('interrupted')),
  ]);
  assert.deepEqual(first, again);
  assert.equal(first.decision.evidence.budgetFingerprint, balance.fingerprint);
  assert.equal(f.beacon.state.gate.list(service, 0, 10).length, 1);
});

test('SIGKILL before a batch exclusion commit leaves no service seeing any revision', async t => {
  const f = await fixture(t);
  await seed(f);
  const seeded = f.beacon.status().seq;
  await f.close();
  // The child publishes the second objective and route, confirms both incidents,
  // then is killed at the exclusion.beforeCommit boundary before any batch frame.
  await crash(f.journal, 'exclusion.beforeCommit');
  await f.open();
  assert.equal(f.beacon.status().seq, seeded + 4);
  assert.deepEqual(f.beacon.state.policy.exclusions(service), []);
  assert.deepEqual(f.beacon.state.policy.exclusions('other'), []);
  assert.ok(f.beacon.state.policy.incident(service, 'edge-incident'));
  assert.ok(f.beacon.state.policy.incident('other', 'partner-incident'));
  const retried = await f.beacon.reviseExclusionBatch([
    makeExclusion(),
    makeExclusion({ service: 'other', incidentId: 'partner-incident', sources: ['foreign'] }),
  ]);
  assert.deepEqual(retried.frames, [seeded + 5, seeded + 6]);
  assert.equal(f.beacon.state.policy.exclusions(service).length, 1);
  assert.equal(f.beacon.state.policy.exclusions('other').length, 1);
});

test('SIGKILL after receiver acceptance resends the same idempotency key without duplicating the receiver record', async t => {
  const sink = await receiver();
  t.after(() => sink.close());
  const f = await fixture(t, { transport: new Webhook(sink.url, 2_000) });
  await seed(f);
  await f.beacon.refresh(service);
  const id = f.beacon.state.alerts.outbox()[0].notice.id;
  await f.close();
  await crash(f.journal, 'alert.afterSend', sink.url);
  assert.equal(sink.accepted.size, 1);
  await f.open();
  assert.equal(f.beacon.state.alerts.notice(id).attempts.length, 0);
  const [attempt] = await f.beacon.dispatch(1);
  assert.equal(attempt.noticeId, id);
  assert.equal(attempt.attempt, 1);
  assert.equal(sink.calls.length, 2);
  assert.equal(sink.accepted.size, 1);
});

test('v1 raw journal and exchange round trip and retain historical evidence', async t => {
  const f = await fixture(t);
  const old = await replay(sampleJournal, { after: 0, limit: 20 });
  assert.equal(old.projection.budgets.require(service, 1).balance.remainingMicros, '-8850000');
  assert.equal(old.projection.budgets.require(service, 2).balance.remainingMicros, '50000');
  const restored = join(f.dir, 'imported.jsonl');
  const result = await importExchange(sampleExchange, restored);
  assert.equal(result.checkpoints, 2);
  assert.equal(result.digest, old.journal.head.digest);
  await assert.rejects(importExchange(sampleExchange, restored), /new journal destination/);
  const file = join(f.dir, 'exported.json');
  assert.equal((await exportExchange(restored, file)).entries, 8);
  assert.deepEqual(JSON.parse(await readFile(file, 'utf8')), JSON.parse(await readFile(sampleExchange, 'utf8')));

  const invalidExchange = JSON.parse(await readFile(sampleExchange, 'utf8'));
  invalidExchange.records.at(-1).checkpoint.totals.remainingMicros = '50001';
  await writeFile(file, JSON.stringify(invalidExchange));
  const absent = join(f.dir, 'invalid.jsonl');
  await assert.rejects(importExchange(file, absent), /checkpoint differs/);
  await assert.rejects(readFile(absent), { code: 'ENOENT' });
});
