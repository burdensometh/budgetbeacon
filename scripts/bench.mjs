import assert from 'node:assert/strict';
import { mkdtemp, rm, stat } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { performance } from 'node:perf_hooks';
import { ManualClock } from '../dist/core/time.js';
import { Beacon } from '../dist/runtime/beacon.js';
import { replay } from '../dist/runtime/replay.js';
import { replayCache } from '../dist/runtime/replay-cache.js';
import { epoch, objective, probe, source } from './scenario.mjs';

function scale(variable, fallback, min, max) {
  const value = Number(process.env[variable] ?? fallback);
  assert.ok(Number.isSafeInteger(value) && value >= min && value <= max, variable);
  return value;
}

const serviceCount = scale('BENCH_SERVICES', 24, 1, 150);
const points = scale('BENCH_POINTS', 2_500, 100, 40_000);
const frames = scale('BENCH_HISTORY_BATCHES', 250, 20, 5_000);
const reads = scale('BENCH_WINDOW_READS', 40_000, 100, 2_000_000);
const directory = await mkdtemp(join(tmpdir(), 'budgetbeacon-bench-'));
const journal = join(directory, 'history.v1.jsonl');
const asOf = epoch + (points + frames + 1) * 100;
const clock = new ManualClock(asOf);
const summaries = [];
let beacon;
let start = performance.now();

function phase(label, operations, checksum, extra = {}) {
  const elapsedMs = performance.now() - start;
  summaries.push({ label, operations, elapsedMs: Number(elapsedMs.toFixed(3)), checksum, ...extra });
  start = performance.now();
}

try {
  beacon = await Beacon.open({ journal, clock });
  for (let index = 0; index < serviceCount; index += 1) {
    const service = 'svc-' + index;
    const name = 'probe-' + index;
    await beacon.publishObjective(objective({ service, calendar: { kind: 'rolling', durationMs: asOf - epoch }, rules: [] }));
    await beacon.routeSource(source(name, { service }));
    for (let offset = 0; offset < points; offset += 1_000) {
      const observations = [];
      for (let seq = offset; seq < Math.min(points, offset + 1_000); seq += 1) {
        observations.push(probe(seq, seq % 401 === 0 ? 'bad' : 'good', epoch + seq * 100, name));
      }
      await beacon.ingest(observations);
    }
  }
  for (let index = 0; index < frames; index += 1) {
    const seq = points + index;
    await beacon.ingest([probe(seq, 'good', epoch + seq * 100, 'probe-0')]);
  }
  const expectedTraffic = serviceCount * points + frames;
  phase('append-long-history', expectedTraffic, beacon.status().digest, { bytes: (await stat(journal)).size, frames: beacon.status().seq });

  let sum = 0n;
  for (let index = 0; index < serviceCount; index += 1) {
    const balance = await beacon.refresh('svc-' + index);
    sum += BigInt(balance.windows[0].traffic.requests);
  }
  assert.equal(sum, BigInt(expectedTraffic));
  phase('recompute-multiple-services', serviceCount, sum.toString());

  let readChecksum = 0n;
  for (let index = 0; index < reads; index += 1) {
    const service = 'svc-' + index % serviceCount;
    const selected = beacon.state.budgets.require(service).windows[1];
    readChecksum += BigInt(selected.traffic.requests);
  }
  assert.ok(readChecksum > 0n);
  phase('read-indexed-windows', reads, readChecksum.toString());

  const expectedHead = beacon.status().digest;
  await beacon.close();
  beacon = undefined;
  replayCache.reset();
  const { journal: observed, projection } = await replay(journal, { limit: 0, after: 0 });
  assert.equal(observed.head.digest, expectedHead);
  assert.equal(projection.ingest.count('svc-0'), points + frames);
  const warmStats = replayCache.getStats();
  phase('verify-and-replay-history', observed.head.seq, observed.head.digest, {
    bytes: observed.validBytes,
    framesParsed: warmStats.framesParsed,
    cache: warmStats,
  });

  // Ten repeated reads of the same proven prefix. The cache must hold so only the first read pays
  // any parsing cost; the remaining nine parse zero frames.
  const repeatReads = Number(process.env.BENCH_REPEAT_READS ?? 10);
  const before = replayCache.getStats();
  let repeatedDigest = null;
  for (let index = 0; index < repeatReads; index += 1) {
    const again = await replay(journal, { limit: 0, after: 0 });
    assert.equal(again.journal.head.digest, expectedHead);
    repeatedDigest = again.journal.head.digest;
  }
  const after = replayCache.getStats();
  phase('repeat-prefix-reads', repeatReads, repeatedDigest, {
    cacheLimit: after.limit,
    cacheEntries: after.entries,
    hits: after.hits - before.hits,
    misses: after.misses - before.misses,
    evictions: after.evictions,
    invalidations: after.invalidations,
    framesParsed: after.framesParsed - before.framesParsed,
  });
  console.log(JSON.stringify({ services: serviceCount, pointsPerService: points, historyBatches: frames, summaries }, null, 2));
} finally {
  await beacon?.close();
  await rm(directory, { recursive: true, force: true });
}
