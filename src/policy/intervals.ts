import type { Interval } from './calendar.js';
import type { Exclusion } from './model.js';

export class ExclusionIndex {
  private readonly all: Interval[];
  private readonly perSource = new Map<string, Interval[]>();

  constructor(exclusions: readonly Exclusion[], bounds: Interval) {
    const global: Interval[] = [];
    for (const exclusion of exclusions) {
      if (exclusion.state !== 'active') {
        continue;
      }
      const span = {
        start: Math.max(bounds.start, exclusion.start),
        end: Math.min(bounds.end, exclusion.end),
      };
      if (span.end <= span.start) {
        continue;
      }
      if (exclusion.sources === null) {
        global.push(span);
        continue;
      }
      for (const source of exclusion.sources) {
        const list = this.perSource.get(source) ?? [];
        list.push(span);
        this.perSource.set(source, list);
      }
    }
    this.all = coalesce(global);
    for (const [source, spans] of this.perSource) {
      this.perSource.set(source, coalesce(spans));
    }
  }

  excludes(source: string, at: number): boolean {
    return contains(this.all, at) || contains(this.perSource.get(source) ?? [], at);
  }
}

function coalesce(spans: Interval[]): Interval[] {
  spans.sort((a, b) => a.start - b.start || a.end - b.end);
  const result: Interval[] = [];
  for (const span of spans) {
    const last = result.at(-1);
    if (last && span.start <= last.end) {
      last.end = Math.max(last.end, span.end);
    } else {
      result.push({ ...span });
    }
  }
  return result;
}

function contains(spans: Interval[], at: number): boolean {
  let low = 0;
  let high = spans.length;
  while (low < high) {
    const pivot = (low + high) >>> 1;
    if (spans[pivot]!.start <= at) {
      low = pivot + 1;
    } else {
      high = pivot;
    }
  }
  return low > 0 && at < spans[low - 1]!.end;
}
