import { readFile } from 'node:fs/promises';
import { dirname, resolve } from 'node:path';
import type { RetryPolicy } from '../alerts/delivery.js';
import { invalid } from '../core/errors.js';
import { HOUR, MINUTE } from '../core/time.js';
import { fields, integer, object, string } from '../core/validation.js';

export interface Config {
  storage: { journal: string };
  http: { host: string; port: number; maxBytes: number };
  notify: { url: string | null; timeoutMs: number; retry: RetryPolicy; intervalMs: number };
  ingest: { futureToleranceMs: number };
  evaluation: { intervalMs: number };
}

export function parseConfig(input: unknown, base: string): Config {
  const data = object(input, 'config');
  fields(data, ['storage', 'http', 'notify', 'ingest', 'evaluation'], 'config');
  const storage = object(data.storage ?? {}, 'storage');
  fields(storage, ['journal'], 'storage');
  const http = object(data.http ?? {}, 'http');
  fields(http, ['host', 'port', 'maxBytes'], 'http');
  const notify = object(data.notify ?? {}, 'notify');
  fields(notify, ['url', 'timeoutMs', 'retry', 'intervalMs'], 'notify');
  const retry = object(notify.retry ?? {}, 'notify.retry');
  fields(retry, ['initialMs', 'maximumMs'], 'notify.retry');
  const ingest = object(data.ingest ?? {}, 'ingest');
  fields(ingest, ['futureToleranceMs'], 'ingest');
  const evaluation = object(data.evaluation ?? {}, 'evaluation');
  fields(evaluation, ['intervalMs'], 'evaluation');
  const initialMs = integer(retry.initialMs ?? 1_000, 'notify.retry.initialMs', 1, HOUR);
  return {
    storage: { journal: resolve(base, string(storage.journal ?? 'var/budgetbeacon.v1.jsonl', 'storage.journal', 400)) },
    http: {
      host: string(http.host ?? '127.0.0.1', 'http.host'),
      port: integer(http.port ?? 8787, 'http.port', 0, 65535),
      maxBytes: integer(http.maxBytes ?? 2_097_152, 'http.maxBytes', 1_024, 8_388_608),
    },
    notify: {
      url: notify.url == null ? null : string(notify.url, 'notify.url', 2_000),
      timeoutMs: integer(notify.timeoutMs ?? 3_000, 'notify.timeoutMs', 10, MINUTE),
      intervalMs: integer(notify.intervalMs ?? 1_000, 'notify.intervalMs', 0, HOUR),
      retry: { initialMs, maximumMs: integer(retry.maximumMs ?? Math.max(initialMs, MINUTE), 'notify.retry.maximumMs', initialMs, 24 * HOUR) },
    },
    ingest: {
      futureToleranceMs: integer(ingest.futureToleranceMs ?? 0, 'ingest.futureToleranceMs', 0, MINUTE),
    },
    evaluation: {
      intervalMs: integer(evaluation.intervalMs ?? 0, 'evaluation.intervalMs', 0, HOUR),
    },
  };
}

export async function loadConfig(path?: string): Promise<Config> {
  if (!path) {
    return parseConfig({}, process.cwd());
  }
  const full = resolve(path);
  const text = await readFile(full, 'utf8');
  try {
    return parseConfig(JSON.parse(text) as unknown, dirname(full));
  } catch (error) {
    if (error instanceof SyntaxError) {
      invalid('configuration must be UTF-8 JSON');
    }
    throw error;
  }
}
