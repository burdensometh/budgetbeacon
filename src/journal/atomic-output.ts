import { link, mkdir, mkdtemp, open, rm } from 'node:fs/promises';
import { dirname, join } from 'node:path';
import { conflict } from '../core/errors.js';
import { JournalLock } from './lock.js';

function errno(error: unknown): string | undefined {
  return (error as NodeJS.ErrnoException | undefined)?.code;
}

interface PublishOptions {
  writerLock: boolean;
  existsMessage: string;
}

/** Stage in the destination's filesystem and publish without replacing an existing file. */
export async function publishFile<T>(
  destination: string,
  options: PublishOptions,
  produce: (temporary: string) => Promise<T>,
): Promise<T> {
  const parent = dirname(destination);
  await mkdir(parent, { recursive: true, mode: 0o700 });
  const lock = options.writerLock ? await JournalLock.take(destination + '.lock') : undefined;
  let directory: string | undefined;
  try {
    directory = await mkdtemp(join(parent, '.budgetbeacon-output-'));
    const temporary = join(directory, 'v1');
    const result = await produce(temporary);
    try {
      await link(temporary, destination);
    } catch (error) {
      if (errno(error) === 'EEXIST') {
        conflict(options.existsMessage);
      }
      throw error;
    }
    const folder = await open(parent, 'r');
    try {
      await folder.sync();
    } finally {
      await folder.close();
    }
    return result;
  } finally {
    try {
      if (directory !== undefined) {
        await rm(directory, { recursive: true, force: true });
      }
    } finally {
      await lock?.release();
    }
  }
}
