import assert from 'node:assert/strict';
import { readFile, writeFile } from 'node:fs/promises';
import test from 'node:test';
import { Beacon } from '../dist/runtime/beacon.js';
import { replay } from '../dist/runtime/replay.js';
import { replayCache, replayWithCache } from '../dist/runtime/replay-cache.js';
import { epoch, makeExclusion, makeIncident, minute, objective, probe, request, service, source } from '../scripts/scenario.mjs';
import { fixture, seed } from './support.mjs';

async function warmed(f) {
  await seed(f);
  await f.beacon.refresh(service);
  await f.beacon.issue(request('first'));
  await f.close();
  const initial = await replay(f.journal, { after: 0, limit: 0 });
  assert.equal(initial.cache.hit, false);
  assert.equal(initial.cache.framesParsed, initial.journal.head.seq);
  return initial;
}

test('repeated reads of an old prefix are served from cache and parse zero frames', async t => {
  const f = await fixture(t);
  replayCache.reset();
  replayCache.setLimit(16);
  const initial = await warmed(f);
  const prefix = initial.journal.head.seq - 1;
  // First read of this shorter prefix derives and caches it; subsequent reads must be free.
  const primed = await replay(f.journal, { through: prefix, after: 0, limit: 0 });
  assert.equal(primed.journal.head.seq, prefix);
  const statsBefore = replayCache.getStats();
  for (let index = 0; index < 10; index += 1) {
    const again = await replay(f.journal, { through: prefix, after: 0, limit: 0 });
    assert.equal(again.cache.hit, true);
    assert.equal(again.cache.framesParsed, 0);
    assert.equal(again.journal.head.seq, prefix);
    assert.equal(again.projection.ingest.count(service), initial.projection.ingest.count(service));
  }
  const statsAfter = replayCache.getStats();
  assert.equal(statsAfter.hits - statsBefore.hits, 10);
  assert.equal(statsAfter.framesParsed - statsBefore.framesParsed, 0);
  assert.equal(statsAfter.limit, 16);
  assert.ok(statsAfter.entries <= 16);
});

test('extending a cached prefix parses only the new frames and still reports the full head', async t => {
  const f = await fixture(t);
  replayCache.reset();
  const initial = await warmed(f);
  const head = initial.journal.head.seq;
  // Prime the shorter prefix, then discard the full-head entry so the extension builds on it.
  await replay(f.journal, { through: head - 1, after: 0, limit: 0 });
  replayCache.remove(f.journal, head);
  const oldPrefix = await replay(f.journal, { through: head - 1, after: 0, limit: 0 });
  assert.equal(oldPrefix.cache.hit, true);
  assert.equal(oldPrefix.cache.framesParsed, 0);
  const extended = await replay(f.journal, { after: 0, limit: 0 });
  assert.equal(extended.cache.hit, true);
  assert.equal(extended.cache.base, head - 1);
  assert.equal(extended.cache.framesParsed, 1);
  assert.equal(extended.journal.head.seq, head);
  assert.deepEqual(extended.projection.gate.get('first'), initial.projection.gate.get('first'));
});

test('appended frames keep old prefix proofs valid while the new prefix sees the new state', async t => {
  const f = await fixture(t);
  replayCache.reset();
  await seed(f);
  await f.beacon.refresh(service);
  await f.close();
  const before = await replay(f.journal, { after: 0, limit: 0 });
  const oldSeq = before.journal.head.seq;
  const oldDigest = before.journal.head.digest;
  const oldCount = before.projection.ingest.count(service);

  await f.open();
  f.clock.advance(minute);
  await f.beacon.ingest([probe(30, 'good', f.clock.now())]);
  await f.close();

  const oldAgain = await replay(f.journal, { through: oldSeq, after: 0, limit: 0 });
  assert.equal(oldAgain.cache.hit, true);
  assert.equal(oldAgain.cache.framesParsed, 0);
  assert.equal(oldAgain.journal.head.digest, oldDigest);
  assert.equal(oldAgain.projection.ingest.count(service), oldCount);

  const grown = await replay(f.journal, { after: 0, limit: 0 });
  assert.equal(grown.journal.head.seq, oldSeq + 1);
  assert.equal(grown.projection.ingest.count(service), oldCount + 1);
});

test('a corrupted or replaced journal is rejected instead of reusing the cached projection', async t => {
  const f = await fixture(t);
  replayCache.reset();
  const initial = await warmed(f);
  const prefix = initial.journal.head.seq;
  const cached = await replay(f.journal, { through: prefix, after: 0, limit: 0 });
  assert.equal(cached.cache.hit, true);

  // Rewrite one complete frame while preserving the newline structure and length.
  const lines = (await readFile(f.journal, 'utf8')).split('\n');
  const target = JSON.parse(lines[1]);
  target.at += 1;
  lines[1] = JSON.stringify(target);
  await writeFile(f.journal, lines.join('\n'));

  await assert.rejects(
    replay(f.journal, { through: prefix, after: 0, limit: 0 }),
    /journal_corrupt|no longer matches its raw|checksum/,
  );
  const stats = replayCache.getStats();
  assert.ok(stats.invalidations >= 1);

  // A later read must re-derive from the bytes and surface the chain/checksum failure itself.
  await assert.rejects(replay(f.journal, { through: prefix, after: 0, limit: 0 }), /journal_corrupt|checksum|raw frames/);
});

test('truncating the journal below a cached prefix invalidates the stale proof', async t => {
  const f = await fixture(t);
  replayCache.reset();
  const initial = await warmed(f);
  const head = initial.journal.validBytes;
  const text = await readFile(f.journal, 'utf8');
  const lines = text.split('\n');
  const shorter = lines.slice(0, 2).join('\n') + '\n';
  await writeFile(f.journal, shorter);

  await assert.rejects(
    replay(f.journal, { through: initial.journal.head.seq, after: 0, limit: 0 }),
    /requested journal entry does not exist|journal_corrupt|no longer matches its raw|lost frames/,
  );
  // The surviving two-frame prefix still replays from its own bytes.
  const surviving = await replay(f.journal, { after: 0, limit: 0 });
  assert.equal(surviving.journal.validBytes, shorter.length);
  assert.ok(surviving.journal.validBytes < head);
});

test('the cache enforces its bounded size with LRU eviction and reports the limit', async t => {
  const f = await fixture(t);
  replayCache.reset();
  replayCache.setLimit(3);
  await seed(f);
  for (let seq = 1; seq <= 5; seq += 1) {
    f.clock.advance(minute);
    await f.beacon.ingest([probe(100 + seq, 'good', f.clock.now())]);
  }
  await f.close();

  // Warm five distinct prefixes into a cache that holds only three.
  const total = (await replay(f.journal, { after: 0, limit: 0 })).journal.head.seq;
  for (let seq = total - 4; seq <= total; seq += 1) {
    await replay(f.journal, { through: seq, after: 0, limit: 0 });
  }
  const stats = replayCache.getStats();
  assert.equal(stats.limit, 3);
  assert.equal(stats.entries, 3);
  assert.ok(stats.evictions >= 3);

  // The most recently requested prefixes remain cached; the oldest ones were evicted.
  const recent = await replay(f.journal, { through: total, after: 0, limit: 0 });
  assert.equal(recent.cache.hit, true);
  assert.equal(recent.cache.framesParsed, 0);
});

test('service-filtered and trace-window replays bypass the cache unchanged', async t => {
  const f = await fixture(t);
  await warmed(f);
  replayCache.reset();
  const filtered = await replay(f.journal, { service, after: 0, limit: 100 });
  assert.equal(filtered.cache, undefined);
  assert.ok(filtered.trace.length > 0);
  const stats = replayCache.getStats();
  assert.equal(stats.hits, 0);
  assert.equal(stats.misses, 0);
});

test('a zero cache limit disables prefix retention while every read stays correct', async t => {
  const f = await fixture(t);
  replayCache.reset();
  replayCache.setLimit(0);
  t.after(() => {
    replayCache.setLimit(16);
    replayCache.reset();
  });
  const initial = await warmed(f);
  const seq = initial.journal.head.seq;
  for (let index = 0; index < 3; index += 1) {
    const again = await replay(f.journal, { through: seq, after: 0, limit: 0 });
    assert.equal(again.journal.head.seq, seq);
    assert.equal(again.cache.hit, false);
    assert.equal(again.cache.framesParsed, seq);
  }
  const stats = replayCache.getStats();
  assert.equal(stats.entries, 0);
  assert.equal(stats.limit, 0);
  // Every retained prefix (the warm read plus three explicit reads) is evicted immediately.
  assert.equal(stats.evictions, 4);
  assert.equal(stats.misses, 4);
});

test('exact cache hits share the read-only projection while extended prefixes stay isolated', async t => {
  const f = await fixture(t);
  replayCache.reset();
  const initial = await warmed(f);
  const seq = initial.journal.head.seq;
  // Exact hits structurally share one proven, read-only projection instance (O(1), no cloning).
  const first = await replayWithCache(f.journal, seq);
  const second = await replayWithCache(f.journal, seq);
  assert.equal(second.projection, first.projection);
  assert.equal(second.cache.framesParsed, 0);

  // Extending a prefix clones the base snapshot first, so building a longer prefix can never
  // mutate the cached shorter prefix.
  replayCache.remove(f.journal, seq);
  const extended = await replayWithCache(f.journal, Number.MAX_SAFE_INTEGER);
  assert.notEqual(extended.projection, first.projection);
  const shorterAgain = await replayWithCache(f.journal, seq - 1);
  assert.equal(shorterAgain.projection.ingest.count(service), initial.projection.ingest.count(service));
});

test('a journal reopened after a torn tail truncation still proves its recovered prefix', async t => {
  const f = await fixture(t);
  replayCache.reset();
  await seed(f);
  await f.beacon.refresh(service);
  const before = await replay(f.journal, { after: 0, limit: 0 });
  const head = before.journal.head.seq;
  await f.close();
  const { appendFile } = await import('node:fs/promises');
  await appendFile(f.journal, '{"v":1,');
  await f.open();
  assert.equal(f.beacon.status().seq, head);
  assert.equal(f.beacon.status().recoveredBytes, '{"v":1,'.length);
  const recovered = await replay(f.journal, { after: 0, limit: 0 });
  assert.equal(recovered.journal.head.seq, head);
  assert.equal(recovered.journal.tornBytes, 0);
});

test('the benchmark helper exposes parse-frame accounting for ten repeated prefix reads', async t => {
  const f = await fixture(t);
  replayCache.reset();
  await warmed(f);
  const seq = (await replay(f.journal, { after: 0, limit: 0 })).journal.head.seq;
  const start = replayCache.getStats();
  for (let index = 0; index < 10; index += 1) {
    const result = await replayWithCache(f.journal, seq);
    assert.equal(result.cache.framesParsed, 0);
  }
  const end = replayCache.getStats();
  assert.equal(end.hits - start.hits, 10);
  assert.equal(end.framesParsed - start.framesParsed, 0);
});

test('objective and route contracts survive a projection snapshot round trip', async t => {
  const f = await fixture(t);
  replayCache.reset();
  await seed(f);
  await f.beacon.publishObjective({ ...objective(), service: 'second', version: 1 });
  await f.beacon.routeSource(source('edge-2', { service: 'second' }));
  await f.close();
  const result = await replayWithCache(f.journal, Number.MAX_SAFE_INTEGER);
  assert.deepEqual(result.projection.policy.objectives('second'), [{ ...objective(), service: 'second', version: 1 }]);
  assert.equal(result.projection.ingest.sourceHistory('edge-2')[0].service, 'second');
  assert.equal(result.projection.policy.services().includes(service), true);
});

test('repeated HTTP receipts, window audits and gate proofs reuse one proven prefix', async t => {
  const f = await fixture(t);
  replayCache.reset();
  await seed(f);
  await f.beacon.confirmIncident(makeIncident());
  await f.beacon.reviseExclusion(makeExclusion());
  await f.listen();
  const issued = await f.call('changes', request('rel-1'));
  assert.ok(['frozen', 'approved'].includes(issued.decision.result));
  // Warm both prefixes (the gate prefix and the budget.basedOn audit prefix).
  await f.call('changes/rel-1/replay');
  await f.call('services/checkout/window-audit?revision=1&window=budget&limit=4');
  await f.call('changes/rel-1/proof');
  const warm = replayCache.getStats();
  for (let index = 0; index < 10; index += 1) {
    const receipt = await f.call('changes/rel-1/replay');
    assert.deepEqual(receipt.decision.decision, issued.decision);
    const audit = await f.call('services/checkout/window-audit?revision=1&window=budget&limit=4');
    assert.ok(audit.examined > 0);
    const proof = await f.call('changes/rel-1/proof');
    assert.equal(proof.evidence.budget, issued.decision.evidence.budgetFingerprint);
  }
  const after = replayCache.getStats();
  assert.equal(after.framesParsed - warm.framesParsed, 0);
  assert.ok(after.hits - warm.hits >= 20);
});
