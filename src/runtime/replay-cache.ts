import { createHash } from 'node:crypto';
import { createReadStream } from 'node:fs';
import { stat } from 'node:fs/promises';
import { BeaconError } from '../core/errors.js';
import { inspectFrames } from '../journal/store.js';
import type { FrameReadReport } from '../journal/store.js';
import type { ChainHead, Frame } from '../journal/format.js';
import { Projection } from './projection.js';
import type { ProjectionSnapshot } from './projection.js';

export interface PrefixEntry {
  seq: number;
  head: ChainHead;
  validBytes: number;
  /**
   * Streaming SHA-256 over the prefix's exact raw bytes. The fast cache-hit proof: re-hashing the
   * byte range detects any replacement or corruption without parsing a single JSON frame.
   */
  rawDigest: string;
  /**
   * One raw-byte hash per frame, used only to assemble the hashes of a longer prefix when a read
   * extends this one, so the older bytes never need rescanning.
   */
  frameHashes: string[];
  /**
   * The proven projection. On an exact cache hit this same instance is returned without cloning:
   * read paths never mutate a replay projection, so structural sharing keeps repeated reads O(1).
   * The detached snapshot is only rebuilt into a fresh instance when extending to a longer prefix.
   */
  projection: Projection;
  snapshot: ProjectionSnapshot;
}

export interface ReplayCacheStats {
  /** Maximum cached prefixes across all journal files. */
  limit: number;
  entries: number;
  hits: number;
  misses: number;
  evictions: number;
  /** Times a cached prefix failed its raw-byte proof and had to be discarded. */
  invalidations: number;
  /** Frames whose JSON payload had to be parsed and projected across all cached reads. */
  framesParsed: number;
}

const defaultLimit = Number(process.env.BUDGETBEACON_REPLAY_CACHE ?? 16);

class ReplayCache {
  private limit: number;
  private readonly slots = new Map<string, Map<number, PrefixEntry>>();
  private readonly stats: ReplayCacheStats;

  constructor(limit: number) {
    this.limit = Number.isSafeInteger(limit) && limit >= 0 ? limit : 16;
    this.stats = {
      limit: this.limit,
      entries: 0,
      hits: 0,
      misses: 0,
      evictions: 0,
      invalidations: 0,
      framesParsed: 0,
    };
  }

  setLimit(limit: number): void {
    this.limit = Number.isSafeInteger(limit) && limit >= 0 ? limit : this.limit;
    this.stats.limit = this.limit;
    this.enforceLimit();
  }

  getStats(): ReplayCacheStats {
    this.stats.entries = this.entryCount();
    return { ...this.stats };
  }

  recordHit(framesParsed: number): void {
    this.stats.hits += 1;
    this.stats.framesParsed += framesParsed;
  }

  recordMiss(framesParsed: number): void {
    this.stats.misses += 1;
    this.stats.framesParsed += framesParsed;
  }

  recordInvalidation(): void {
    this.stats.invalidations += 1;
  }

  reset(): void {
    this.slots.clear();
    this.stats.entries = 0;
    this.stats.hits = 0;
    this.stats.misses = 0;
    this.stats.evictions = 0;
    this.stats.invalidations = 0;
    this.stats.framesParsed = 0;
  }

  private entryCount(): number {
    let entries = 0;
    for (const prefixes of this.slots.values()) {
      entries += prefixes.size;
    }
    return entries;
  }

  private enforceLimit(): void {
    let entries = this.entryCount();
    while (entries > this.limit) {
      // Map iteration follows insertion order, so the least recently used slot/prefix is evicted.
      const oldestPath = this.slots.keys().next().value as string | undefined;
      if (oldestPath === undefined) {
        break;
      }
      const prefixes = this.slots.get(oldestPath)!;
      const oldestSeq = prefixes.keys().next().value as number | undefined;
      if (oldestSeq === undefined) {
        this.slots.delete(oldestPath);
        continue;
      }
      prefixes.delete(oldestSeq);
      this.stats.evictions += 1;
      entries -= 1;
      if (prefixes.size === 0) {
        this.slots.delete(oldestPath);
      }
    }
    this.stats.entries = entries;
  }

  private touch(path: string, entry: PrefixEntry): void {
    // Re-insert so LRU order follows most recent use.
    const prefixes = this.slots.get(path);
    if (!prefixes) {
      return;
    }
    prefixes.delete(entry.seq);
    prefixes.set(entry.seq, entry);
    this.slots.delete(path);
    this.slots.set(path, prefixes);
  }

  /**
   * The cached prefix whose proven bytes end closest to the requested sequence. A prefix longer
   * than the request is still a valid starting point: its projection is rebuilt and the extra
   * frames are simply never replayed when stopping earlier.
   */
  candidate(path: string, through: number): PrefixEntry | null {
    const prefixes = this.slots.get(path);
    if (!prefixes || prefixes.size === 0) {
      return null;
    }
    let chosen: PrefixEntry | null = null;
    for (const entry of prefixes.values()) {
      if (chosen === null) {
        chosen = entry;
      } else if (entry.seq <= through) {
        // Prefer the longest prefix that does not extend past the request.
        if (chosen.seq > through || entry.seq > chosen.seq) {
          chosen = entry;
        }
      } else if (chosen.seq > through && entry.seq < chosen.seq) {
        // Both overshoot the request: keep the shortest overshoot as the cheapest fallback.
        chosen = entry;
      }
    }
    if (chosen) {
      this.touch(path, chosen);
    }
    return chosen;
  }

  store(path: string, entry: PrefixEntry): void {
    let prefixes = this.slots.get(path);
    if (!prefixes) {
      prefixes = new Map();
      this.slots.set(path, prefixes);
    }
    prefixes.set(entry.seq, entry);
    this.enforceLimit();
  }

  /** Drop every cached prefix for a journal whose stored bytes no longer prove out. */
  invalidate(path: string): void {
    if (this.slots.delete(path)) {
      this.recordInvalidation();
    }
  }

  /** Remove a single cached prefix, e.g. to force an incremental rebuild in tests. */
  remove(path: string, seq: number): void {
    const prefixes = this.slots.get(path);
    if (prefixes?.delete(seq) && prefixes.size === 0) {
      this.slots.delete(path);
    }
  }
}

export const replayCache = new ReplayCache(defaultLimit);

/**
 * Re-prove a cached prefix by streaming one SHA-256 over its exact raw bytes. This parses no JSON
 * and runs no projection logic; any replaced or corrupted byte changes the digest, so a stale
 * cached projection can never be reused. Returns true when the prefix already spans every byte in
 * the file, so a "read to latest head" request knows there are no new frames to parse.
 */
async function verifyEntry(path: string, entry: PrefixEntry): Promise<boolean> {
  const hasher = createHash('sha256');
  if (entry.validBytes > 0) {
    const stream = createReadStream(path, { start: 0, end: entry.validBytes - 1 });
    try {
      for await (const chunk of stream) {
        hasher.update(chunk as Buffer);
      }
    } finally {
      stream.destroy();
    }
  }
  if (hasher.digest('hex') !== entry.rawDigest) {
    replayCache.invalidate(path);
    throw new BeaconError('journal_corrupt', 'cached journal prefix no longer matches its raw bytes', 500);
  }
  const { size } = await stat(path);
  return size === entry.validBytes;
}

/** Streaming SHA-256 over the raw newline-terminated bytes of a complete prefix. */
async function rawDigestOf(path: string, bytes: number): Promise<string> {
  const hasher = createHash('sha256');
  if (bytes > 0) {
    const stream = createReadStream(path, { start: 0, end: bytes - 1 });
    try {
      for await (const chunk of stream) {
        hasher.update(chunk as Buffer);
      }
    } finally {
      stream.destroy();
    }
  }
  return hasher.digest('hex');
}

export interface CachedReplay {
  journal: FrameReadReport;
  projection: Projection;
  cache: {
    hit: boolean;
    base: number;
    framesParsed: number;
  };
}

/**
 * Replay a whole-journal prefix with a bounded projection cache. Repeated reads of an already
 * proven prefix parse zero frames and share the cached projection instance; reads that extend a
 * cached prefix clone its snapshot once and only parse the new frames.
 */
export async function replayWithCache(
  path: string,
  through: number,
  selectionTrace?: (frame: Frame, projection: Projection) => void,
): Promise<CachedReplay> {
  const base = replayCache.candidate(path, through);
  if (base) {
    const spansWholeFile = await verifyEntry(path, base);
    // An exact sequence match, or a "read to latest head" request whose cached prefix already
    // covers every frame on disk, is served without parsing a single frame.
    if (base.seq === through || (through === Number.MAX_SAFE_INTEGER && spansWholeFile)) {
      replayCache.recordHit(0);
      return {
        journal: {
          head: base.head,
          validBytes: base.validBytes,
          tornBytes: 0,
          frames: 0,
          frameHashes: base.frameHashes,
          rawDigest: base.rawDigest,
        },
        projection: base.projection,
        cache: { hit: true, base: base.seq, framesParsed: 0 },
      };
    }
    if (base.seq < through) {
      // Clone once so the cached base projection stays untouched while the longer prefix is built.
      const projection = Projection.restore(base.snapshot);
      const report = await inspectFrames(
        path,
        frame => {
          projection.apply(frame);
          selectionTrace?.(frame, projection);
        },
        through,
        { startByte: base.validBytes, startHead: base.head },
      );
      replayCache.recordHit(report.frames);
      // Cache the newly proven, longer prefix so future reads of it are free while the old prefix
      // entry remains available for shorter historical requests.
      if (report.tornBytes === 0) {
        replayCache.store(path, {
          seq: report.head.seq,
          head: report.head,
          validBytes: report.validBytes,
          rawDigest: await rawDigestOf(path, report.validBytes),
          frameHashes: [...base.frameHashes, ...report.frameHashes],
          projection,
          snapshot: projection.snapshot(),
        });
      }
      return {
        journal: report,
        projection,
        cache: { hit: true, base: base.seq, framesParsed: report.frames },
      };
    }
    // The only cached prefix extends past the request; projections cannot be rolled backwards,
    // so replay the shorter prefix from byte zero and remember it for next time.
    return fullReplay(path, through, selectionTrace);
  }

  return fullReplay(path, through, selectionTrace);
}

async function fullReplay(
  path: string,
  through: number,
  selectionTrace?: (frame: Frame, projection: Projection) => void,
): Promise<CachedReplay> {
  const projection = new Projection();
  const report = await inspectFrames(
    path,
    frame => {
      projection.apply(frame);
      selectionTrace?.(frame, projection);
    },
    through,
  );
  replayCache.recordMiss(report.frames);
  if (report.tornBytes === 0 && report.rawDigest !== null) {
    replayCache.store(path, {
      seq: report.head.seq,
      head: report.head,
      validBytes: report.validBytes,
      rawDigest: report.rawDigest,
      frameHashes: report.frameHashes,
      projection,
      snapshot: projection.snapshot(),
    });
  }
  return {
    journal: report,
    projection,
    cache: { hit: false, base: 0, framesParsed: report.frames },
  };
}
