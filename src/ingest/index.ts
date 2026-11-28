import { compareText, equal, indexAtOrAfter, key, ordered } from '../core/identity.js';
import { conflict, invalid, missing } from '../core/errors.js';
import type { Counter, Observation, RecordedObservation, SourceRoute, Watermark } from './model.js';
import { recordedObservation } from './model.js';

export function observationKey(row: Observation): string {
  return key(row.source, row.generation, row.sequence);
}

export function compareObservations(a: Observation, b: Observation): number {
  return a.at - b.at ||
    compareText(a.source, b.source) ||
    compareText(a.generation, b.generation) ||
    a.sequence - b.sequence;
}

function streamKey(row: RecordedObservation): string {
  return key(row.observation.source, row.observation.generation, row.route.effectiveAt);
}

export interface ObservationSlice {
  rows: readonly RecordedObservation[];
  predecessors: ReadonlyMap<string, RecordedObservation & { observation: Counter }>;
  inputCount: number;
}

export function counterStream(row: RecordedObservation): string {
  return streamKey(row);
}

interface StreamIndex {
  rows: RecordedObservation[];
  sources: Map<string, RecordedObservation[]>;
}

export interface ObservationQuery {
  start: number;
  end: number;
  source?: string;
  after: number;
  limit: number;
}

export interface ObservationPage {
  service: string;
  revision: number;
  rows: RecordedObservation[];
  next: number | null;
}

export class IngestIndex {
  private routes = new Map<string, SourceRoute[]>();
  private observations = new Map<string, RecordedObservation>();
  private arrival = new Map<RecordedObservation, number>();
  private bySource = new Map<string, RecordedObservation[]>();
  private services = new Map<string, StreamIndex>();
  private watermarks = new Map<string, Watermark>();
  private newestBySource = new Map<string, number>();
  private revisions = new Map<string, number>();

  prepareRoute(route: SourceRoute): boolean {
    const revisions = this.routes.get(route.source) ?? [];
    const same = revisions.find(row => row.effectiveAt === route.effectiveAt);
    if (same) {
      if (!equal(same, route)) {
        conflict('source route already exists at this effective time');
      }
      return false;
    }
    const newestAccepted = this.newestBySource.get(route.source);
    if (newestAccepted !== undefined && route.effectiveAt <= newestAccepted) {
      conflict('source route would retroactively reassign accepted observations');
    }
    return true;
  }

  addRoute(route: SourceRoute): void {
    if (!this.prepareRoute(route)) {
      conflict('source route repeated in the journal');
    }
    const revisions = this.routes.get(route.source) ?? [];
    const index = indexAtOrAfter(revisions, route.effectiveAt, row => row.effectiveAt);
    revisions.splice(index, 0, route);
    this.routes.set(route.source, revisions);
  }

  resolve(source: string, at: number): SourceRoute {
    const revisions = this.routes.get(source) ?? [];
    const position = indexAtOrAfter(revisions, at + 1, row => row.effectiveAt);
    const route = revisions[position - 1];
    if (!route) {
      missing('no route for source ' + source + ' at observation time');
    }
    return route;
  }

  sourceHistory(source?: string): SourceRoute[] {
    if (source !== undefined) {
      return [...(this.routes.get(source) ?? [])];
    }
    return ordered(this.routes.keys(), value => value).flatMap(key => this.routes.get(key)!);
  }

  prepare(rows: readonly Observation[], receivedAt: number, futureTolerance: number): {
    accepted: RecordedObservation[];
    duplicate: number;
    late: number;
  } {
    const accepted = new Map<string, RecordedObservation>();
    const stagingWatermarks = new Map<string, Watermark>();
    let duplicate = 0;
    let late = 0;
    for (const row of rows) {
      const identity = observationKey(row);
      const known = accepted.get(identity) ?? this.observations.get(identity);
      if (known) {
        if (!equal(known.observation, row)) {
          conflict('observation identity has different data: ' + identity);
        }
        duplicate += 1;
        continue;
      }
      if (row.at > receivedAt + futureTolerance) {
        invalid('observation exceeds allowed clock skew');
      }
      const route = this.resolve(row.source, row.at);
      const recorded = recordedObservation({ observation: row, route, receivedAt });
      const watermarkId = key(row.source, row.generation);
      const watermark = stagingWatermarks.get(watermarkId) ?? this.watermarks.get(watermarkId);
      if (watermark && (row.at < watermark.latestAt || row.sequence < watermark.largestSequence)) {
        late += 1;
      }
      stagingWatermarks.set(watermarkId, advanceWatermark(watermark, row));
      accepted.set(identity, recorded);
    }
    return { accepted: Array.from(accepted.values()), duplicate, late };
  }

  record(rows: readonly RecordedObservation[], revision: number): void {
    const byService = new Map<string, RecordedObservation[]>();
    const bySource = new Map<string, RecordedObservation[]>();
    for (const row of rows) {
      const obs = row.observation;
      const identity = observationKey(obs);
      if (this.observations.has(identity)) {
        conflict('observation repeated in the journal');
      }
      if (!equal(this.resolve(obs.source, obs.at), row.route)) {
        conflict('persisted observation route does not match the source contract');
      }
      this.observations.set(identity, row);
      this.arrival.set(row, this.observations.size);
      const group = byService.get(row.route.service) ?? [];
      group.push(row);
      byService.set(row.route.service, group);
      const sourceGroup = bySource.get(obs.source) ?? [];
      sourceGroup.push(row);
      bySource.set(obs.source, sourceGroup);
      const waterKey = key(obs.source, obs.generation);
      this.watermarks.set(waterKey, advanceWatermark(this.watermarks.get(waterKey), obs));
      this.newestBySource.set(obs.source, Math.max(this.newestBySource.get(obs.source) ?? 0, obs.at));
    }
    for (const [service, batch] of byService) {
      const current = this.services.get(service) ?? { rows: [], sources: new Map() };
      batch.sort((a, b) => compareObservations(a.observation, b.observation));
      current.rows = merge(current.rows, batch);
      const counters = new Map<string, RecordedObservation[]>();
      for (const row of batch) {
        if (row.observation.kind === 'counter') {
          const stream = streamKey(row);
          const streamRows = counters.get(stream) ?? [];
          streamRows.push(row);
          counters.set(stream, streamRows);
        }
      }
      for (const [stream, streamRows] of counters) {
        current.sources.set(stream, merge(current.sources.get(stream) ?? [], streamRows));
      }
      this.services.set(service, current);
      this.revisions.set(service, revision);
    }
    for (const [source, batch] of bySource) {
      batch.sort((a, b) => compareObservations(a.observation, b.observation));
      this.bySource.set(source, merge(this.bySource.get(source) ?? [], batch));
    }
  }

  serviceRevision(service: string): number {
    return this.revisions.get(service) ?? 0;
  }

  watermarksFor(source?: string): Watermark[] {
    return ordered(this.watermarks.values(), row => key(row.source, row.generation))
      .filter(row => source === undefined || row.source === source);
  }

  slice(service: string, start: number, end: number): ObservationSlice {
    const index = this.services.get(service);
    const at = (row: RecordedObservation) => row.observation.at;
    const predecessors = new Map<string, RecordedObservation & { observation: Counter }>();
    if (!index) {
      return { rows: [], predecessors, inputCount: 0 };
    }
    const left = indexAtOrAfter(index.rows, start, at);
    const right = indexAtOrAfter(index.rows, end, at);
    const rows = index.rows.slice(left, right);
    const streams = new Set<string>();
    for (const row of rows) {
      if (row.observation.kind === 'counter') {
        streams.add(streamKey(row));
      }
    }
    for (const stream of streams) {
      const streamRows = index.sources.get(stream)!;
      const offset = indexAtOrAfter(streamRows, start, at);
      const previous = streamRows[offset - 1];
      if (previous?.observation.kind === 'counter') {
        predecessors.set(stream, previous as RecordedObservation & { observation: Counter });
      }
    }
    return { rows, predecessors, inputCount: rows.length + predecessors.size };
  }

  count(service: string): number {
    return this.services.get(service)?.rows.length ?? 0;
  }

  arrivalOrder(row: RecordedObservation): number {
    return this.arrival.get(row) ?? 0;
  }

  readings(source: string, start: number, end: number): RecordedObservation[] {
    const readings = this.bySource.get(source) ?? [];
    const at = (row: RecordedObservation): number => row.observation.at;
    const left = indexAtOrAfter(readings, start, at);
    const right = indexAtOrAfter(readings, end, at);
    return readings.slice(left, right);
  }

  lastReading(source: string, start: number, end: number): RecordedObservation | undefined {
    const readings = this.bySource.get(source) ?? [];
    const right = indexAtOrAfter(readings, end, row => row.observation.at);
    const row = readings[right - 1];
    return row && row.observation.at >= start ? row : undefined;
  }

  page(service: string, query: ObservationQuery): ObservationPage {
    const index = this.services.get(service)?.rows ?? [];
    const left = indexAtOrAfter(index, query.start, row => row.observation.at);
    const right = indexAtOrAfter(index, query.end, row => row.observation.at);
    const rows: RecordedObservation[] = [];
    let matching = 0;
    let next: number | null = null;
    for (let offset = left; offset < right; offset += 1) {
      const row = index[offset]!;
      if (query.source !== undefined && row.observation.source !== query.source) {
        continue;
      }
      matching += 1;
      if (matching <= query.after) {
        continue;
      }
      if (rows.length === query.limit) {
        next = matching - 1;
        break;
      }
      rows.push(row);
    }
    return { service, revision: this.serviceRevision(service), rows, next };
  }

  /** Plain, deeply detached state used by the replay prefix cache. */
  snapshot(): IngestSnapshot {
    return {
      routes: structuredClone(this.routes),
      observations: structuredClone(this.observations),
      arrival: new Map(Array.from(this.arrival.entries(), ([row, order]) => [observationKey(row.observation), order])),
      bySource: structuredClone(this.bySource),
      services: structuredClone(this.services),
      watermarks: structuredClone(this.watermarks),
      newestBySource: new Map(this.newestBySource),
      revisions: new Map(this.revisions),
    };
  }

  static restore(snapshot: IngestSnapshot): IngestIndex {
    const index = new IngestIndex();
    index.routes = structuredClone(snapshot.routes);
    index.observations = structuredClone(snapshot.observations);
    index.arrival = new Map(
      Array.from(snapshot.arrival.entries(), ([identity, order]) => [index.observations.get(identity)!, order]),
    );
    index.bySource = structuredClone(snapshot.bySource);
    index.services = structuredClone(snapshot.services);
    index.watermarks = structuredClone(snapshot.watermarks);
    index.newestBySource = new Map(snapshot.newestBySource);
    index.revisions = new Map(snapshot.revisions);
    return index;
  }
}

export interface IngestSnapshot {
  routes: Map<string, SourceRoute[]>;
  observations: Map<string, RecordedObservation>;
  arrival: Map<string, number>;
  bySource: Map<string, RecordedObservation[]>;
  services: Map<string, StreamIndex>;
  watermarks: Map<string, Watermark>;
  newestBySource: Map<string, number>;
  revisions: Map<string, number>;
}

function advanceWatermark(previous: Watermark | undefined, row: Observation): Watermark {
  return {
    source: row.source,
    generation: row.generation,
    largestSequence: Math.max(previous?.largestSequence ?? row.sequence, row.sequence),
    latestAt: Math.max(previous?.latestAt ?? row.at, row.at),
    received: (previous?.received ?? 0) + 1,
  };
}

function merge(current: RecordedObservation[], added: RecordedObservation[]): RecordedObservation[] {
  if (current.length === 0) {
    return added;
  }
  if (compareObservations(current.at(-1)!.observation, added[0]!.observation) < 0) {
    for (const row of added) {
      current.push(row);
    }
    return current;
  }
  const output: RecordedObservation[] = [];
  let left = 0;
  let right = 0;
  while (left < current.length && right < added.length) {
    if (compareObservations(current[left]!.observation, added[right]!.observation) <= 0) {
      output.push(current[left++]!);
    } else {
      output.push(added[right++]!);
    }
  }
  for (; left < current.length; left += 1) {
    output.push(current[left]!);
  }
  for (; right < added.length; right += 1) {
    output.push(added[right]!);
  }
  return output;
}
