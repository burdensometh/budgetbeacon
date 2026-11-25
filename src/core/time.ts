import { invalid } from './errors.js';
import { integer } from './validation.js';

export const SECOND = 1_000;
export const MINUTE = 60 * SECOND;
export const HOUR = 60 * MINUTE;
export const DAY = 24 * HOUR;
export const MAX_TIME = Date.UTC(9999, 11, 31, 23, 59, 59, 999);

export function timestamp(value: unknown, label: string): number {
  if (typeof value === 'number') {
    return integer(value, label, 0, MAX_TIME);
  }
  if (
    typeof value !== 'string' ||
    !/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{3})?Z$/.test(value)
  ) {
    invalid(label + ' must be UTC ISO-8601 or Unix milliseconds');
  }
  const padded = value.includes('.') ? value : value.replace('Z', '.000Z');
  const date = new Date(value);
  if (!Number.isFinite(date.getTime()) || date.toISOString() !== padded || date.getTime() < 0) {
    invalid(label + ' is not a supported date');
  }
  return date.getTime();
}

export function timeSpan(start: number, end: number, label: string): void {
  if (end <= start) {
    invalid(label + ' end must follow its start');
  }
}

export interface Clock {
  now(): number;
}

export const systemClock: Clock = { now: () => Date.now() };

export class ManualClock implements Clock {
  private current: number;

  constructor(at: number) {
    this.current = timestamp(at, 'clock');
  }

  now(): number {
    return this.current;
  }

  set(at: number): void {
    this.current = timestamp(at, 'clock');
  }

  advance(ms: number): void {
    this.set(this.current + integer(ms, 'advance'));
  }
}
