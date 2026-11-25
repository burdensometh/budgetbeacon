import { createReadStream } from 'node:fs';
import { BeaconError, invalid } from '../core/errors.js';
import type { Beacon } from '../runtime/beacon.js';
import { observation } from './model.js';
import type { Observation } from './model.js';

const lineLimit = 16 * 1024;
const utf8 = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });

interface InputLine {
  number: number;
  observation: Observation;
}

export interface ImportStats {
  read: number;
  accepted: number;
  duplicate: number;
  late: number;
  batches: number;
  lastFrame: number | null;
}

function message(error: unknown): string {
  return error instanceof Error ? error.message : 'unknown error';
}

function decode(parts: Buffer[], length: number, number: number): InputLine | undefined {
  let text: string;
  try {
    text = utf8.decode(Buffer.concat(parts, length));
  } catch {
    invalid('observation file line ' + number + ' is not UTF-8');
  }
  if (text.trim() === '') {
    return undefined;
  }
  try {
    return { number, observation: observation(JSON.parse(text) as unknown) };
  } catch (error) {
    invalid('observation file line ' + number + ': ' + message(error));
  }
}

async function* parse(path: string): AsyncGenerator<InputLine> {
  const input = createReadStream(path);
  let parts: Buffer[] = [];
  let length = 0;
  let number = 0;
  try {
    for await (const chunk of input) {
      const data = chunk as Buffer;
      let offset = 0;
      while (offset < data.length) {
        const newline = data.indexOf(10, offset);
        const end = newline === -1 ? data.length : newline;
        const part = data.subarray(offset, end);
        length += part.length;
        if (length > lineLimit) {
          invalid('observation file line ' + (number + 1) + ' exceeds 16 KiB');
        }
        parts.push(part);
        if (newline === -1) {
          break;
        }
        number += 1;
        const reading = decode(parts, length, number);
        parts = [];
        length = 0;
        offset = end + 1;
        if (reading) {
          yield reading;
        }
      }
    }
    if (length > 0) {
      const reading = decode(parts, length, number + 1);
      if (reading) {
        yield reading;
      }
    }
  } finally {
    input.destroy();
  }
}

export async function ingestFile(beacon: Beacon, path: string, batchSize: number): Promise<ImportStats> {
  const stats: ImportStats = { read: 0, accepted: 0, duplicate: 0, late: 0, batches: 0, lastFrame: null };
  let batch: InputLine[] = [];
  async function write(): Promise<void> {
    if (batch.length === 0) {
      return;
    }
    const result = await beacon.ingest(batch.map(row => row.observation)).catch((error: unknown) => {
      const code = error instanceof BeaconError ? error.code : 'file_ingest_failed';
      const status = error instanceof BeaconError ? error.status : 500;
      const span = batch[0]!.number + '-' + batch.at(-1)!.number;
      throw new BeaconError(code, 'observation lines ' + span + ': ' + message(error), status);
    });
    stats.read += batch.length;
    stats.accepted += result.accepted;
    stats.duplicate += result.duplicate;
    stats.late += result.late;
    stats.batches += 1;
    stats.lastFrame = result.frame ?? stats.lastFrame;
    batch = [];
  }
  for await (const row of parse(path)) {
    batch.push(row);
    if (batch.length === batchSize) {
      await write();
    }
  }
  await write();
  return stats;
}
