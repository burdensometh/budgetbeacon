import { createReadStream } from 'node:fs';
import { access, mkdir, open } from 'node:fs/promises';
import type { FileHandle } from 'node:fs/promises';
import { dirname } from 'node:path';
import { BeaconError, unavailable } from '../core/errors.js';
import type { JournalEvent } from './events.js';
import { encodeFrame, genesis, maxFrameBytes, readFrame, sealFrame } from './format.js';
import type { ChainHead, Frame } from './format.js';
import { JournalLock } from './lock.js';

type Visitor = (frame: Frame) => void;

export interface ReadReport {
  head: ChainHead;
  validBytes: number;
  tornBytes: number;
}

function explain(error: unknown): string {
  return error instanceof Error ? error.message : 'unknown data error';
}

export async function inspect(path: string, visit: Visitor, through = Number.MAX_SAFE_INTEGER): Promise<ReadReport> {
  if (through === 0) {
    await access(path);
    return { head: { ...genesis }, validBytes: 0, tornBytes: 0 };
  }
  const stream = createReadStream(path);
  let head = genesis;
  let validBytes = 0;
  let chunks: Buffer[] = [];
  let bytes = 0;
  let oversizedTail = false;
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
        try {
          if (oversizedTail) {
            throw new Error('entry exceeds the v1 journal frame size');
          }
          const frame = readFrame(Buffer.concat(chunks, bytes), head);
          visit(frame);
          head = { seq: frame.seq, at: frame.at, digest: frame.digest };
        } catch (error) {
          throw new BeaconError('journal_corrupt', 'entry ' + (head.seq + 1) + ': ' + explain(error), 500);
        }
        validBytes += bytes + 1;
        chunks = [];
        bytes = 0;
        oversizedTail = false;
        start = newline + 1;
        if (head.seq === through) {
          return { head, validBytes, tornBytes: 0 };
        }
      }
    }
    return { head, validBytes, tornBytes: bytes };
  } finally {
    stream.destroy();
  }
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

  /**
   * Atomically append a chain of frames. All frames share one write and one
   * fsync, so a crash exposes either the whole chain or none of it. Each frame
   * is projected only after the combined payload has been persisted.
   */
  async appendBatch(events: ReadonlyArray<{ event: JournalEvent; at: number }>): Promise<Frame[]> {
    if (this.failed || this.closing) {
      unavailable('journal needs to reopen before accepting a write');
    }
    if (events.length === 0) {
      return [];
    }
    const frames: Frame[] = [];
    let head = this.current;
    for (const entry of events) {
      const frame = sealFrame(head, entry.event, entry.at);
      frames.push(frame);
      head = { seq: frame.seq, at: frame.at, digest: frame.digest };
    }
    const payload = Buffer.concat(frames.map(encodeFrame));
    try {
      const { bytesWritten } = await this.file.write(payload);
      if (bytesWritten !== payload.length) {
        throw new Error('incomplete journal write');
      }
      await this.file.sync();
      for (const frame of frames) {
        this.apply(frame);
        this.current = { seq: frame.seq, at: frame.at, digest: frame.digest };
      }
      return frames;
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
