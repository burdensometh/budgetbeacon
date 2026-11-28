import { conflict, missing } from '../core/errors.js';
import { compareText, equal, indexAtOrAfter, key, ordered } from '../core/identity.js';
import type { Exclusion, Incident, ServiceObjective } from './model.js';

export function incidentKey(service: string, incidentId: string): string {
  return key(service, incidentId);
}

export class PolicyIndex {
  private contracts = new Map<string, ServiceObjective[]>();
  private incidents = new Map<string, Incident>();
  private claimedAlerts = new Map<string, string>();
  private revisions = new Map<string, Exclusion[]>();
  private exclusionsByService = new Map<string, Map<string, Exclusion>>();
  private serviceExclusionRevision = new Map<string, number>();

  prepareObjective(row: ServiceObjective): boolean {
    const history = this.contracts.get(row.service) ?? [];
    const same = history[row.version - 1];
    if (same) {
      if (!equal(same, row)) {
        conflict('objective version already has a different contract');
      }
      return false;
    }
    const previous = history.at(-1);
    if (row.version !== history.length + 1 || (previous && row.effectiveAt <= previous.effectiveAt)) {
      conflict('objective versions must follow increasing effective times');
    }
    return true;
  }

  publishObjective(row: ServiceObjective): void {
    if (!this.prepareObjective(row)) {
      conflict('objective repeated in journal');
    }
    const contracts = this.contracts.get(row.service) ?? [];
    contracts.push(row);
    this.contracts.set(row.service, contracts);
  }

  objectiveAt(service: string, asOf: number): ServiceObjective {
    const contracts = this.contracts.get(service) ?? [];
    const index = indexAtOrAfter(contracts, asOf + 1, row => row.effectiveAt);
    const contract = contracts[index - 1];
    if (!contract) {
      missing('no effective objective for ' + service);
    }
    return contract;
  }

  objectiveVersion(service: string, version: number): ServiceObjective | undefined {
    return this.contracts.get(service)?.[version - 1];
  }

  objectives(service: string): ServiceObjective[] {
    return [...(this.contracts.get(service) ?? [])];
  }

  services(): string[] {
    return Array.from(this.contracts.keys()).sort(compareText);
  }

  prepareIncident(input: Omit<Incident, 'confirmedAt'>): Incident | undefined {
    const identity = incidentKey(input.service, input.id);
    const current = this.incidents.get(identity);
    if (current) {
      const { confirmedAt: _, ...previous } = current;
      if (!equal(input, previous)) {
        conflict('incident already has different confirmation evidence');
      }
    }
    if (input.fromAlert !== null) {
      const previous = this.claimedAlerts.get(key(input.service, input.fromAlert));
      if (previous !== undefined && previous !== identity) {
        conflict('alert episode already confirms another incident');
      }
    }
    return current;
  }

  confirm(row: Incident): void {
    const { confirmedAt: _, ...input } = row;
    if (this.prepareIncident(input)) {
      conflict('incident repeated in journal');
    }
    const identity = incidentKey(row.service, row.id);
    this.incidents.set(identity, row);
    if (row.fromAlert !== null) {
      this.claimedAlerts.set(key(row.service, row.fromAlert), identity);
    }
  }

  incident(service: string, id: string): Incident {
    const row = this.incidents.get(incidentKey(service, id));
    if (!row) {
      missing('incident has not been confirmed for ' + service);
    }
    return row;
  }

  incidentHistory(service: string): Incident[] {
    return ordered(this.incidents.values(), row => incidentKey(row.service, row.id))
      .filter(row => row.service === service);
  }

  prepareExclusion(input: Omit<Exclusion, 'recordedAt'>): Exclusion | undefined {
    this.incident(input.service, input.incidentId);
    const history = this.revisions.get(incidentKey(input.service, input.incidentId)) ?? [];
    const current = history[input.revision - 1];
    if (current) {
      const { recordedAt: _, ...previous } = current;
      if (!equal(input, previous)) {
        conflict('exclusion revision already has different scope');
      }
      return current;
    }
    if (input.revision !== history.length + 1 || (input.revision === 1 && input.state === 'revoked')) {
      conflict('exclusion requires an initial active revision and contiguous revisions');
    }
    return undefined;
  }

  revise(row: Exclusion, revision: number): void {
    const { recordedAt: _, ...input } = row;
    if (this.prepareExclusion(input)) {
      conflict('exclusion repeated in journal');
    }
    const identity = incidentKey(row.service, row.incidentId);
    const history = this.revisions.get(identity) ?? [];
    history.push(row);
    this.revisions.set(identity, history);
    const latest = this.exclusionsByService.get(row.service) ?? new Map<string, Exclusion>();
    latest.set(row.incidentId, row);
    this.exclusionsByService.set(row.service, latest);
    this.serviceExclusionRevision.set(row.service, revision);
  }

  exclusions(service: string): Exclusion[] {
    return ordered(this.exclusionsByService.get(service)?.values() ?? [], row => row.incidentId);
  }

  exclusionHistory(service: string, incidentId: string): Exclusion[] {
    return [...(this.revisions.get(incidentKey(service, incidentId)) ?? [])];
  }

  exclusionRevision(service: string): number {
    return this.serviceExclusionRevision.get(service) ?? 0;
  }

  snapshot(): PolicySnapshot {
    return {
      contracts: structuredClone(this.contracts),
      incidents: structuredClone(this.incidents),
      claimedAlerts: new Map(this.claimedAlerts),
      revisions: structuredClone(this.revisions),
      exclusionsByService: structuredClone(this.exclusionsByService),
      serviceExclusionRevision: new Map(this.serviceExclusionRevision),
    };
  }

  static restore(snapshot: PolicySnapshot): PolicyIndex {
    const index = new PolicyIndex();
    index.contracts = structuredClone(snapshot.contracts);
    index.incidents = structuredClone(snapshot.incidents);
    index.claimedAlerts = new Map(snapshot.claimedAlerts);
    index.revisions = structuredClone(snapshot.revisions);
    index.exclusionsByService = structuredClone(snapshot.exclusionsByService);
    index.serviceExclusionRevision = new Map(snapshot.serviceExclusionRevision);
    return index;
  }
}

export interface PolicySnapshot {
  contracts: Map<string, ServiceObjective[]>;
  incidents: Map<string, Incident>;
  claimedAlerts: Map<string, string>;
  revisions: Map<string, Exclusion[]>;
  exclusionsByService: Map<string, Map<string, Exclusion>>;
  serviceExclusionRevision: Map<string, number>;
}
