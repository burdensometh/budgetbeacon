import { createHash } from 'node:crypto';

/** Stable for persisted JSON, independent of object property insertion order. */
export function canonical(value: unknown): string {
  if (value === null || typeof value === 'boolean' || typeof value === 'string') {
    return JSON.stringify(value);
  }
  if (typeof value === 'number' && Number.isFinite(value)) {
    return JSON.stringify(value);
  }
  if (Array.isArray(value)) {
    return '[' + value.map((item: unknown) => canonical(item)).join(',') + ']';
  }
  if (value !== null && typeof value === 'object') {
    const record = value as Record<string, unknown>;
    const entries = Object.keys(record).sort().map(
      key => JSON.stringify(key) + ':' + canonical(record[key]),
    );
    return '{' + entries.join(',') + '}';
  }
  throw new TypeError('fingerprints require JSON data');
}

export function hash(domain: string, value: unknown): string {
  return createHash('sha256').update(domain).update('\0').update(canonical(value)).digest('hex');
}

export function equal(left: unknown, right: unknown): boolean {
  return canonical(left) === canonical(right);
}

export function compareText(left: string, right: string): number {
  return left < right ? -1 : left > right ? 1 : 0;
}

export function key(...parts: (string | number)[]): string {
  return JSON.stringify(parts);
}

export function ordered<T>(values: Iterable<T>, identify: (item: T) => string): T[] {
  return Array.from(values).sort((a, b) => compareText(identify(a), identify(b)));
}

export function indexAtOrAfter<T>(rows: readonly T[], time: number, at: (row: T) => number): number {
  let left = 0;
  let right = rows.length;
  while (left < right) {
    const pivot = left + Math.floor((right - left) / 2);
    if (at(rows[pivot]!) < time) {
      left = pivot + 1;
    } else {
      right = pivot;
    }
  }
  return left;
}
