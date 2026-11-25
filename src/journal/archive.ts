import { createReadStream, createWriteStream } from 'node:fs';
import { open } from 'node:fs/promises';
import { pipeline } from 'node:stream/promises';
import { conflict, invalid } from '../core/errors.js';
import { equal } from '../core/identity.js';
import { replay } from '../runtime/replay.js';
import { publishFile } from './atomic-output.js';
import type { ChainHead } from './format.js';
import type { ReadReport } from './store.js';

export interface ArchiveResult {
  version: 1;
  head: ChainHead;
  bytes: number;
}

async function capture(source: string, through?: number): Promise<ReadReport> {
  const { journal } = await replay(source, { through, limit: 0, after: 0 });
  if (journal.head.seq === 0) {
    invalid('journal archive requires a nonempty durable prefix');
  }
  return journal;
}

async function copyPrefix(source: string, destination: string, bytes: number): Promise<void> {
  await pipeline(
    createReadStream(source, { end: bytes - 1 }),
    createWriteStream(destination, { flags: 'wx', mode: 0o600 }),
  );
  const file = await open(destination, 'r+');
  try {
    await file.sync();
  } finally {
    await file.close();
  }
}

async function verifyCopy(temporary: string, expected: ReadReport): Promise<ArchiveResult> {
  const verified = await capture(temporary);
  if (
    verified.tornBytes !== 0 ||
    verified.validBytes !== expected.validBytes ||
    !equal(verified.head, expected.head)
  ) {
    conflict('archived data no longer matches the selected durable prefix');
  }
  return { version: 1, head: verified.head, bytes: verified.validBytes };
}

export async function snapshotJournal(source: string, destination: string, through?: number): Promise<ArchiveResult> {
  const expected = await capture(source, through);
  return publishFile(destination, { writerLock: false, existsMessage: 'archive destination already exists' }, async temporary => {
    await copyPrefix(source, temporary, expected.validBytes);
    return verifyCopy(temporary, expected);
  });
}

export async function restoreJournal(source: string, destination: string): Promise<ArchiveResult> {
  const expected = await capture(source);
  if (expected.tornBytes !== 0) {
    conflict('archive input contains an unterminated tail');
  }
  return publishFile(destination, { writerLock: true, existsMessage: 'restore requires a new journal destination' }, async temporary => {
    await copyPrefix(source, temporary, expected.validBytes);
    return verifyCopy(temporary, expected);
  });
}
