import type { IndexedDecision } from '../changegate/ledger.js';
import type { AlertEpisode } from '../alerts/model.js';
import { conflict } from '../core/errors.js';
import { equal } from '../core/identity.js';
import type { Exclusion } from '../policy/model.js';
import type { ServiceObjective } from '../policy/model.js';
import { replay } from './replay.js';
import type { TraceRow } from './replay.js';

export interface GateProof {
  entry: number;
  parent: number;
  objective: ServiceObjective;
  exclusions: Exclusion[];
  alerts: AlertEpisode[];
  evidence: {
    budget: string;
    freeze: string | null;
    basedOn: number;
    sourceEntry: number | null;
    observationsEntry: number | null;
    exclusionEntry: number | null;
  };
  recentServiceEvents: TraceRow[];
}

export async function gateProof(path: string, selected: IndexedDecision): Promise<GateProof> {
  const through = selected.entry;
  const service = selected.decision.request.service;
  const { projection } = await replay(path, { through, limit: 0, after: 0 });
  const replayed = projection.gate.get(selected.decision.request.id);
  if (!equal(replayed, selected)) {
    conflict('change decision differs from the selected journal prefix');
  }
  const reference = replayed.decision.evidence;
  const balance = projection.budgets.fingerprint(reference.budgetFingerprint);
  const atPublication = await replay(path, {
    through: balance.basedOn,
    limit: 32,
    after: Math.max(0, balance.basedOn - 32),
    service,
  });
  return {
    entry: through,
    parent: through - 1,
    objective: balance.objective,
    exclusions: atPublication.projection.policy.exclusions(service)
      .filter(row => row.state === 'active' && row.start < balance.asOf),
    alerts: reference.criticalEpisodes.map(id => projection.alerts.episode(service, id)),
    evidence: {
      budget: balance.fingerprint,
      freeze: balance.freeze?.fingerprint ?? null,
      basedOn: balance.basedOn,
      sourceEntry: balance.evidence.sourceRevision || null,
      observationsEntry: balance.evidence.serviceObservationRevision || null,
      exclusionEntry: balance.evidence.serviceExclusionRevision || null,
    },
    recentServiceEvents: atPublication.trace,
  };
}
