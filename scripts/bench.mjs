import assert from 'node:assert/strict';
import { mkdtemp, rm, stat } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { performance } from 'node:perf_hooks';
import { ManualClock } from '../dist/core/time.js';
import { Beacon } from '../dist/runtime/beacon.js';
import { replay } from '../dist/runtime/replay.js';
import { evaluateWindows } from '../dist/windows/engine.js';
import { periodFor } from '../dist/policy/calendar.js';
import { windowSpecs } from '../dist/budget/calculate.js';
import { epoch, minute, objective, probe, source } from './scenario.mjs';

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

  // Twelve heavily overlapping windows for one service: one budget window plus
  // eleven rolling spans, all ending at the same asOf and covering the same tail.
  const overlapService = 'svc-overlap';
  const overlapSource = 'probe-overlap';
  const overlapRules = Array.from({ length: 5 }, (unused, index) => ({
    id: 'rule-' + index,
    shortMs: (index + 2) * minute,
    longMs: (index + 7) * minute,
    threshold: 2,
    recovery: 1,
    openAfter: 1,
    resolveAfter: 1,
    severity: 'critical',
  }));
  const overlapObjective = objective({
    service: overlapService,
    calendar: { kind: 'rolling', durationMs: asOf - epoch },
    gateShortMs: minute,
    rules: overlapRules,
  });
  await beacon.publishObjective(overlapObjective);
  await beacon.routeSource(source(overlapSource, { service: overlapService }));
  const overlapPoints = 4_000;
  const overlapStart = asOf + 100;
  const overlapEnd = overlapStart + overlapPoints * 100;
  const overlapAsOf = overlapEnd + 100;
  clock.set(overlapAsOf);
  for (let offset = 0; offset < overlapPoints; offset += 1_000) {
    const observations = [];
    for (let seq = offset; seq < Math.min(overlapPoints, offset + 1_000); seq += 1) {
      observations.push(probe(seq, seq % 301 === 0 ? 'bad' : 'good', overlapStart + seq * 100, overlapSource));
    }
    await beacon.ingest(observations);
  }
  const overlapSpecs = windowSpecs(overlapObjective, overlapAsOf, periodFor(overlapObjective.calendar, overlapAsOf));
  assert.equal(overlapSpecs.length, 12);
  const overlapRounds = 50;
  let overlapChecksum = 0n;
  let aggregate;
  for (let round = 0; round < overlapRounds; round += 1) {
    const result = evaluateWindows(
      beacon.state.ingest,
      overlapObjective,
      beacon.state.policy.exclusions(overlapService),
      overlapSpecs,
    );
    assert.equal(result.windows.length, 12);
    if (round === 0) {
      aggregate = { ...result.counters };
    } else {
      for (const key of Object.keys(aggregate)) {
        aggregate[key] += result.counters[key];
      }
    }
    overlapChecksum += BigInt(result.windows[11].traffic.requests)
      + BigInt(result.windows[11].traffic.errors)
      + BigInt(result.windows[11].excluded.requests);
  }
  // The legacy per-window loops re-walk every contribution once per covering
  // window; the sweep examines each contribution a single time. Require at least
  // the headline halving, and prove feed totals still match the legacy walk.
  assert.ok(aggregate.contributionRows * overlapRounds > 0);
  assert.ok(
    aggregate.contributionRows * 2 <= aggregate.repeatedRowExaminations,
    'repeated contribution examinations must at least halve',
  );
  assert.equal(aggregate.windowFeeds, aggregate.repeatedRowExaminations);
  const reduction = 1 - aggregate.contributionRows / aggregate.repeatedRowExaminations;
  phase('overlapping-window-sweep', overlapRounds, overlapChecksum.toString(), {
    windows: overlapSpecs.length,
    contributionRowsPerRound: aggregate.contributionRows / overlapRounds,
    legacyExaminationsPerRound: aggregate.repeatedRowExaminations / overlapRounds,
    sweepFeedsPerRound: aggregate.windowFeeds / overlapRounds,
    canonicalEncodingsPerRound: aggregate.canonicalEncodings / overlapRounds,
    legacyRouteScansPerRound: aggregate.repeatedRouteScans / overlapRounds,
    routeScansPerRound: aggregate.routeScans / overlapRounds,
    examinationReduction: Number(reduction.toFixed(4)),
  });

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
  const { journal: observed, projection } = await replay(journal, { limit: 0, after: 0 });
  assert.equal(observed.head.digest, expectedHead);
  assert.equal(projection.ingest.count('svc-0'), points + frames);
  phase('verify-and-replay-history', observed.head.seq, observed.head.digest, { bytes: observed.validBytes });
  console.log(JSON.stringify({ services: serviceCount, pointsPerService: points, historyBatches: frames, summaries }, null, 2));
} finally {
  await beacon?.close();
  await rm(directory, { recursive: true, force: true });
}
