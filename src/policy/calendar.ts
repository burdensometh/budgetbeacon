import { DAY, timeSpan } from '../core/time.js';
import type { Calendar } from './model.js';

export interface Interval {
  start: number;
  end: number;
}

export interface BudgetPeriod extends Interval {
  id: string;
}

const zoned = new Map<string, Intl.DateTimeFormat>();

function dayAt(at: number, zone: string): number {
  let formatter = zoned.get(zone);
  if (!formatter) {
    formatter = new Intl.DateTimeFormat('en-CA', {
      timeZone: zone,
      calendar: 'iso8601',
      numberingSystem: 'latn',
      year: 'numeric',
      month: '2-digit',
      day: '2-digit',
    });
    zoned.set(zone, formatter);
  }
  const parts = formatter.formatToParts(at);
  const read = (which: Intl.DateTimeFormatPartTypes) => Number(parts.find(part => part.type === which)!.value);
  return Date.UTC(read('year'), read('month') - 1, read('day'));
}

/** Find the first UTC instant at or beyond a civil date, including skipped midnights. */
function localBoundary(day: number, zone: string): number {
  let low = day - 2 * DAY;
  let high = day + 2 * DAY;
  while (high - low > 1) {
    const middle = Math.floor((low + high) / 2);
    if (dayAt(middle, zone) < day) {
      low = middle;
    } else {
      high = middle;
    }
  }
  return high;
}

export function periodFor(calendar: Calendar, asOf: number): BudgetPeriod {
  if (calendar.kind === 'rolling') {
    return {
      id: 'rolling:' + calendar.durationMs,
      start: Math.max(0, asOf - calendar.durationMs),
      end: asOf,
    };
  }
  const day = dayAt(asOf, calendar.timeZone);
  const date = new Date(day);
  const first = calendar.kind === 'local-day' ? day : Date.UTC(date.getUTCFullYear(), date.getUTCMonth(), 1);
  const next = calendar.kind === 'local-day' ? day + DAY : Date.UTC(date.getUTCFullYear(), date.getUTCMonth() + 1, 1);
  const start = Math.max(0, localBoundary(first, calendar.timeZone));
  const end = localBoundary(next, calendar.timeZone);
  timeSpan(start, end, 'budget period');
  const civil = new Date(first).toISOString().slice(0, calendar.kind === 'local-day' ? 10 : 7);
  return { id: calendar.timeZone + ':' + civil, start, end };
}
