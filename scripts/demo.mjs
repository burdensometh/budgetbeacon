import assert from 'node:assert/strict';
import { chmod, copyFile, mkdir, mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { constants } from 'node:fs';
import { Webhook } from '../dist/alerts/delivery.js';
import { ManualClock } from '../dist/core/time.js';
import { listen } from '../dist/http/server.js';
import { exportExchange } from '../dist/journal/v1-exchange.js';
import { Beacon } from '../dist/runtime/beacon.js';
import { receiver } from './receiver.mjs';
import { epoch, makeExclusion, makeIncident, minute, objective, request, sampleBatch, service, source } from './scenario.mjs';

const directory = await mkdtemp(join(tmpdir(), 'budgetbeacon-demo-'));
const journal = join(directory, 'demo.v1.jsonl');
const writeSample = process.argv[2] === '--write-sample';
const clock = new ManualClock(epoch);
const sink = await receiver();
let beacon;
let server;

async function call(path, data) {
  const response = await fetch(server.origin + '/v1/' + path, data === undefined ? undefined : {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify(data),
  });
  const result = await response.json();
  assert.equal(response.status, 200, JSON.stringify(result));
  return result;
}

try {
  beacon = await Beacon.open({ journal, clock, transport: new Webhook(sink.url, 2_000) });
  server = await listen(beacon, { journal, port: 0, host: '127.0.0.1', maxBytes: 1_000_000 });
  await call('objectives', objective());
  await call('sources', source('edge'));
  await call('sources', source('proxy', { kind: 'counter', modulus: 100 }));
  clock.advance(3 * minute);
  const ingestion = await call('observations', { observations: sampleBatch() });
  assert.equal(ingestion.accepted, 6);
  const first = await call('services/' + service + '/budget', {});
  assert.equal(first.balance.remainingMicros, '-8850000');
  const open = (await call('services/' + service + '/alerts')).episodes[0];
  assert.equal(open.opened.signal, 'breaching');
  let blocked;
  if (!writeSample) {
    blocked = await call('changes', request('release-before-exclusion'));
    assert.equal(blocked.decision.result, 'frozen');
    assert.equal((await call('dispatch', {})).attempts[0].status, 202);
  }
  await call('incidents', makeIncident(open.id));
  await call('exclusions', makeExclusion());
  const second = await call('services/' + service + '/budget', {});
  assert.equal(second.balance.remainingMicros, '50000');
  if (writeSample) {
    await server.close();
    server = undefined;
    await beacon.close();
    beacon = undefined;
    const output = resolve(process.argv[3] ?? 'samples');
    await mkdir(output, { recursive: true });
    await exportExchange(journal, join(output, 'checkout.v1.exchange.json'));
    await copyFile(journal, join(output, 'checkout.v1.jsonl'), constants.COPYFILE_EXCL);
    await chmod(join(output, 'checkout.v1.jsonl'), 0o644);
    console.log(JSON.stringify({ revisions: [first.revision, second.revision], finalDigest: second.fingerprint }));
  } else {
    const approved = await call('changes', request('release-after-exclusion'));
    assert.equal(approved.decision.result, 'approved');
    assert.equal((await call('dispatch', {})).attempts[0].status, 202);
    const old = await call('changes/release-before-exclusion/replay');
    assert.deepEqual(old.decision, blocked);
    assert.equal(old.budget.fingerprint, first.fingerprint);
    const report = await call('services/' + service + '/reconciliation?from=1&to=2');
    assert.deepEqual(report.changes, ['exclusions']);
    const archived = await call('services/' + service + '/window-audit?revision=2&window=budget');
    assert.equal(archived.rows.filter(row => row.excluded).length, 4);
    const transitions = [...sink.accepted.values()].map(notice => notice.transition);
    assert.deepEqual(transitions, ['opened', 'resolved']);
    const expectedHead = beacon.status().digest;
    await server.close();
    server = undefined;
    await beacon.close();
    beacon = await Beacon.open({ journal, clock, transport: new Webhook(sink.url, 2_000) });
    assert.equal(beacon.status().digest, expectedHead);
    assert.equal(beacon.state.gate.get('release-after-exclusion').decision.fingerprint, approved.decision.fingerprint);
    assert.equal(beacon.state.alerts.outbox(service).length, 0);
    console.log(JSON.stringify({
      service,
      acceptedObservations: ingestion.accepted,
      budgetBeforeMicros: first.balance.remainingMicros,
      budgetAfterMicros: second.balance.remainingMicros,
      decisions: [blocked.decision.result, approved.decision.result],
      notifications: transitions,
      archivedDecisionVerified: true,
      journalHead: expectedHead,
    }, null, 2));
  }
} finally {
  await server?.close();
  await beacon?.close();
  await sink.close();
  await rm(directory, { recursive: true, force: true });
}
