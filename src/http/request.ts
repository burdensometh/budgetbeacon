import type { IncomingMessage, ServerResponse } from 'node:http';
import { BeaconError, invalid } from '../core/errors.js';
import { timestamp } from '../core/time.js';
import { id, integerText } from '../core/validation.js';

const utf8 = new TextDecoder('utf-8', { fatal: true });

export class Query {
  private readonly values = new Map<string, string>();

  constructor(parameters: URLSearchParams) {
    for (const [key, value] of parameters) {
      if (this.values.has(key)) {
        invalid('duplicate query field ' + key);
      }
      this.values.set(key, value);
    }
  }

  allow(...keys: string[]): void {
    for (const key of this.values.keys()) {
      if (!keys.includes(key)) {
        invalid('unknown query field ' + key);
      }
    }
  }

  get(key: string): string | undefined {
    return this.values.get(key);
  }

  require(key: string): string {
    const value = this.get(key);
    if (value === undefined) {
      invalid('missing query field ' + key);
    }
    return value;
  }

  int(key: string, min: number, max: number): number | undefined {
    const value = this.get(key);
    if (value === undefined) {
      return undefined;
    }
    return integerText(value, 'query field ' + key, min, max);
  }

  time(key: string): number | undefined {
    const value = this.get(key);
    if (value === undefined) {
      return undefined;
    }
    return timestamp(/^\d+$/.test(value) ? Number(value) : value, key);
  }

  identifier(key: string): string | undefined {
    const value = this.get(key);
    return value === undefined ? undefined : id(value, key);
  }
}

export function address(target: string): { path: string[]; query: Query } {
  if (!target.startsWith('/') || target.startsWith('//') || target.includes('#') || target.length > 4_096) {
    invalid('expected a relative HTTP request target of at most 4096 characters');
  }
  const mark = target.indexOf('?');
  const pathPart = mark === -1 ? target : target.slice(0, mark);
  const queryPart = mark === -1 ? '' : target.slice(mark + 1);
  const raw = pathPart === '/' ? [] : pathPart.slice(1).split('/');
  const path = raw.map(part => {
    let value: string;
    try {
      value = decodeURIComponent(part);
    } catch {
      invalid('path contains invalid URI encoding');
    }
    if (!value || value.includes('/') || value.includes('\\') || value === '.' || value === '..') {
      invalid('path contains an invalid segment');
    }
    return value;
  });
  return { path, query: new Query(new URLSearchParams(queryPart)) };
}

export async function readJson(request: IncomingMessage, maxBytes: number): Promise<unknown> {
  const type = request.headers['content-type']?.split(';', 1)[0]?.trim().toLowerCase();
  if (type !== 'application/json') {
    throw new BeaconError('unsupported_media_type', 'content type must be application/json', 415);
  }
  const declared = request.headers['content-length'];
  if (declared !== undefined && Number(declared) > maxBytes) {
    tooLarge(maxBytes);
  }
  const chunks: Buffer[] = [];
  let length = 0;
  for await (const value of request.iterator({ destroyOnReturn: false })) {
    const chunk = value as Buffer;
    length += chunk.length;
    if (length > maxBytes) {
      tooLarge(maxBytes);
    }
    chunks.push(chunk);
  }
  try {
    return JSON.parse(utf8.decode(Buffer.concat(chunks, length))) as unknown;
  } catch {
    invalid('body must be UTF-8 JSON');
  }
}

function tooLarge(limit: number): never {
  throw new BeaconError('body_too_large', 'JSON body exceeds ' + limit + ' bytes', 413);
}

export function respond(response: ServerResponse, status: number, value: unknown): void {
  const body = JSON.stringify(value) + '\n';
  response.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'content-length': Buffer.byteLength(body),
    'cache-control': 'no-store',
    'x-content-type-options': 'nosniff',
  });
  response.end(body);
}

export function failure(response: ServerResponse, error: unknown): void {
  if (response.destroyed) {
    return;
  }
  if (error instanceof BeaconError) {
    if ([413, 415].includes(error.status)) {
      response.setHeader('connection', 'close');
    }
    respond(response, error.status, { error: { code: error.code, message: error.message } });
  } else {
    respond(response, 500, { error: { code: 'internal_error', message: 'request could not be completed' } });
  }
}
