import { open, readFile, unlink } from 'node:fs/promises';
import { hostname } from 'node:os';
import { conflict } from '../core/errors.js';

interface Owner {
  pid: number;
  host: string;
}

function code(error: unknown): string | undefined {
  return (error as NodeJS.ErrnoException | undefined)?.code;
}

export class JournalLock {
  private released = false;

  private constructor(private readonly path: string) {}

  static async take(path: string): Promise<JournalLock> {
    const lock = await open(path, 'wx', 0o600).catch((error: unknown) => {
      if (code(error) === 'EEXIST') {
        conflict('journal writer lock exists; use offline lock recovery after an unclean exit');
      }
      throw error;
    });
    try {
      const owner: Owner = { pid: process.pid, host: hostname() };
      await lock.writeFile(JSON.stringify(owner) + '\n');
      await lock.sync();
      await lock.close();
    } catch (error) {
      await lock.close().catch(() => undefined);
      await unlink(path).catch(() => undefined);
      throw error;
    }
    return new JournalLock(path);
  }

  async release(): Promise<void> {
    if (this.released) {
      return;
    }
    // Releasing a lock means leaving no owner file behind. A missing file
    // already satisfies that, so treat it as released rather than failing.
    // This also covers journals published into place from a scratch directory,
    // whose lock lived beside the scratch file rather than the final path.
    await unlink(this.path).catch((error: unknown) => {
      if (code(error) !== 'ENOENT') {
        throw error;
      }
    });
    this.released = true;
  }
}

/** Run offline in the same host and PID namespace that owned the journal. */
export async function releaseStaleLock(path: string): Promise<boolean> {
  const recovery = await JournalLock.take(path + '.recovery');
  try {
    let original: string;
    try {
      original = await readFile(path, 'utf8');
    } catch (error) {
      if (code(error) === 'ENOENT') {
        return false;
      }
      throw error;
    }
    let owner: Partial<Owner>;
    try {
      owner = JSON.parse(original) as Owner;
    } catch {
      conflict('writer lock metadata is incomplete; verify writer shutdown before removing it offline');
    }
    if (!owner || owner.host !== hostname() || typeof owner.pid !== 'number' ||
        !Number.isSafeInteger(owner.pid) || owner.pid <= 1) {
      conflict('writer lock owner cannot be verified in this host');
    }
    try {
      process.kill(owner.pid, 0);
      conflict('journal writer process is still alive');
    } catch (error) {
      if (code(error) !== 'ESRCH') {
        throw error;
      }
    }
    if (await readFile(path, 'utf8') !== original) {
      conflict('writer lock changed during recovery');
    }
    await unlink(path);
    return true;
  } finally {
    await recovery.release();
  }
}
