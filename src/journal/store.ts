import { createHash } from 'node:crypto';
import { createReadStream } from 'node:fs';
import { access, mkdir, open } from 'node:fs/promises';
import type { FileHandle } from 'node:fs/promises';
import { dirname } from 'node:path';
import { BeaconError, unavailable } from '../core/errors.js';
import type { JournalEvent } from './events.js';
import { encodeFrame, genesis, maxFrameBytes, rawFrameHash, readFrame, sealFrame } from './format.js';
import type { ChainHead, Frame } from './format.js';
import { JournalLock } from './lock.js';
import { replayCache } from '../runtime/replay-cache.js';

type Visitor = (frame: Frame) => void;

export interface ReadReport {
  head: ChainHead;
  validBytes: number;
  tornBytes: number;
}

export interface FrameReadReport extends ReadReport {
  /** Complete frames whose JSON payload was parsed and whose digest chain was verified. */
  frames: number;
  /**
   * One cheap raw-byte hash per complete frame scanned, in sequence. For a byte-zero scan these
   * cover the whole prefix; for a resumed scan only the newly read frames. This lets the replay
   * cache assemble the frame hashes of a longer prefix without rescanning the older bytes.
   */
  frameHashes: string[];
  /**
   * Single streaming SHA-256 over every raw newline-terminated byte of the scan. Populated for a
   * byte-zero scan (used as the fast cache-hit proof); null when resuming from an offset.
   */
  rawDigest: string | null;
}

export interface InspectOptions {
  /** Resume a chain-verified scan at this absolute byte offset instead of byte zero. */
  startByte?: number;
  /** Chain head at startByte; required together with startByte, defaults to genesis. */
  startHead?: ChainHead;
}

function explain(error: unknown): string {
  return error instanceof Error ? error.message : 'unknown data error';
}

export async function inspectFrames(
  path: string,
  visit: Visitor,
  through = Number.MAX_SAFE_INTEGER,
  options: InspectOptions = {},
): Promise<FrameReadReport> {
  const startByte = options.startByte ?? 0;
  if (through === 0) {
    if (startByte !== 0) {
      throw new BeaconError('journal_corrupt', 'cannot resume a scan to an empty prefix', 500);
    }
    await access(path);
    return { head: { ...genesis }, validBytes: 0, tornBytes: 0, frames: 0, frameHashes: [], rawDigest: createHash('sha256').digest('hex') };
  }
  const stream = createReadStream(path, { start: startByte });
  let head: ChainHead = startByte === 0 ? genesis : { ...(options.startHead ?? genesis) };
  let validBytes = startByte;
  let chunks: Buffer[] = [];
  let bytes = 0;
  let frames = 0;
  let oversizedTail = false;
  // Even resumed scans collect the raw hashes of the new frames so a longer cached prefix can be
  // assembled from the base prefix hashes plus these.
  const frameHashes: string[] = [];
  // A byte-zero scan also streams one digest over the whole prefix, which is the fast cache proof.
  const whole = startByte === 0 ? createHash('sha256') : null;
  try {
    for await (const value of stream) {
      const input = value as Buffer;
      let start = 0;
      while (start < input.length) {
        const newline = input.indexOf(10, start);
        const end = newline < 0 ? input.length : newline;
        const part = input.subarray(start, end);
        bytes += part.length;
        if (bytes + 1 > maxFrameBytes) {
          chunks = [];
          oversizedTail = true;
        } else {
          chunks.push(part);
        }
        if (newline < 0) {
          break;
        }
        const frameBytes = bytes + 1;
        const rawLine = Buffer.concat([...chunks, input.subarray(newline, newline + 1)], frameBytes);
        frameHashes.push(rawFrameHash(rawLine));
        // Only complete, newline-terminated frames contribute to the prefix digest; an
        // unterminated tail is excluded, matching the cached validBytes range.
        whole?.update(rawLine);
        try {
          if (oversizedTail) {
            throw new Error('entry exceeds the v1 journal frame size');
          }
          const frame = readFrame(rawLine.subarray(0, bytes), head);
          visit(frame);
          head = { seq: frame.seq, at: frame.at, digest: frame.digest };
          frames += 1;
        } catch (error) {
          throw new BeaconError('journal_corrupt', 'entry ' + (head.seq + 1) + ': ' + explain(error), 500);
        }
        validBytes += frameBytes;
        chunks = [];
        bytes = 0;
        oversizedTail = false;
        start = newline + 1;
        if (head.seq === through) {
          return { head, validBytes, tornBytes: 0, frames, frameHashes, rawDigest: whole ? whole.digest('hex') : null };
        }
      }
    }
    return { head, validBytes, tornBytes: bytes, frames, frameHashes, rawDigest: whole ? whole.digest('hex') : null };
  } finally {
    stream.destroy();
  }
}

export function inspect(path: string, visit: Visitor, through = Number.MAX_SAFE_INTEGER): Promise<ReadReport> {
  return inspectFrames(path, visit, through);
}

async function syncDirectory(path: string): Promise<void> {
  const parent = await open(dirname(path), 'r');
  try {
    await parent.sync();
  } finally {
    await parent.close();
  }
}

export class Journal {
  private failed = false;
  private closing: Promise<void> | undefined;

  private constructor(
    private readonly file: FileHandle,
    private readonly lock: JournalLock,
    private readonly apply: Visitor,
    private current: ChainHead,
    readonly recoveredBytes: number,
  ) {}

  static async open(path: string, apply: Visitor): Promise<Journal> {
    await mkdir(dirname(path), { recursive: true, mode: 0o700 });
    const lock = await JournalLock.take(path + '.lock');
    let file: FileHandle | undefined;
    try {
      file = await open(path, 'a+', 0o600);
      await syncDirectory(path);
      const report = await inspect(path, apply);
      if (report.tornBytes > 0) {
        // Truncation rewrites the tail, so cached prefix proofs must be re-proven from raw bytes.
        replayCache.invalidate(path);
        await file.truncate(report.validBytes);
        await file.sync();
      }
      return new Journal(file, lock, apply, report.head, report.tornBytes);
    } catch (error) {
      await file?.close().catch(() => undefined);
      await lock.release();
      throw error;
    }
  }

  head(): ChainHead {
    return { ...this.current };
  }

  writable(): boolean {
    return !this.failed && this.closing === undefined;
  }

  async append(event: JournalEvent, at: number): Promise<Frame> {
    if (this.failed || this.closing) {
      unavailable('journal needs to reopen before accepting a write');
    }
    const frame = sealFrame(this.current, event, at);
    const payload = encodeFrame(frame);
    try {
      const { bytesWritten } = await this.file.write(payload);
      if (bytesWritten !== payload.length) {
        throw new Error('incomplete journal write');
      }
      await this.file.sync();
      this.apply(frame);
      this.current = { seq: frame.seq, at: frame.at, digest: frame.digest };
      return frame;
    } catch (error) {
      this.failed = true;
      throw new BeaconError('journal_unavailable', 'journal write requires recovery: ' + explain(error), 503);
    }
  }

  close(): Promise<void> {
    this.closing ??= this.finish();
    return this.closing;
  }

  private async finish(): Promise<void> {
    try {
      await this.file.close();
    } finally {
      await this.lock.release();
    }
  }
}
