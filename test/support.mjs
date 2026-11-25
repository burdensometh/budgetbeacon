import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { ManualClock } from '../dist/core/time.js';
import { listen } from '../dist/http/server.js';
import { Beacon } from '../dist/runtime/beacon.js';
import { epoch, minute, objective, sampleBatch, source } from '../scripts/scenario.mjs';

export async function fixture(t, options = {}) {
  const dir = await mkdtemp(join(tmpdir(), 'budgetbeacon-test-'));
  const journal = join(dir, 'store.v1.jsonl');
  const clock = new ManualClock(epoch);
  let beacon;
  let server;
  t.after(async () => {
    await server?.close();
    await beacon?.close();
    await rm(dir, { recursive: true, force: true });
  });

  const f = {
    dir, journal, clock,
    get beacon() { return beacon; },
    async open(overrides = {}) {
      beacon = await Beacon.open({ journal, clock, ...options, ...overrides });
      return beacon;
    },
    async close() {
      await server?.close();
      server = undefined;
      await beacon?.close();
      beacon = undefined;
    },
    async listen() {
      server = await listen(beacon, { port: 0, host: '127.0.0.1', journal, maxBytes: 8_192 });
      return server.origin;
    },
    async call(path, body, options = {}) {
      const response = await fetch(server.origin + '/v1/' + path, {
        method: options.method ?? (body === undefined ? 'GET' : 'POST'),
        headers: { 'content-type': options.type ?? 'application/json' },
        body: body === undefined ? undefined : JSON.stringify(body),
      });
      const result = await response.json();
      assert.equal(response.status, options.status ?? 200, JSON.stringify(result));
      return result;
    },
  };

  await f.open();
  return f;
}

export async function seed(f, withSamples = true, contract = objective()) {
  await f.beacon.publishObjective(contract);
  await f.beacon.routeSource(source('edge', { service: contract.service }));
  await f.beacon.routeSource(source('proxy', { service: contract.service, kind: 'counter', modulus: 100 }));
  f.clock.advance(3 * minute);
  if (withSamples) {
    await f.beacon.ingest(sampleBatch());
  }
}
