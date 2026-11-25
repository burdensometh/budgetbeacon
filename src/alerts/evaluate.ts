import { rollingId } from '../budget/calculate.js';
import type { BudgetBalance } from '../budget/model.js';
import { hash } from '../core/identity.js';
import type { Rule } from '../policy/model.js';
import { burnCompare, hasWindowData } from '../windows/model.js';
import type { AlertEpisode, AlertEvaluation, AlertNotice, AlertSignal, AlertStatus } from './model.js';

export interface AlertTransition {
  status: AlertStatus;
  episode: AlertEpisode | null;
  notice: AlertNotice | null;
}

export function evaluateAlerts(
  budget: BudgetBalance,
  previous: ReadonlyMap<string, AlertStatus>,
  episodes: ReadonlyMap<string, AlertEpisode>,
): AlertTransition[] {
  const { objective } = budget;
  const transitions: AlertTransition[] = [];
  for (const rule of objective.rules) {
    const prior = previous.get(rule.id);
    const evaluated = evaluateRule(budget, rule);
    transitions.push(advance(evaluated, rule, prior, episodes));
  }
  for (const [ruleId, prior] of previous) {
    if (objective.rules.some(rule => rule.id === ruleId) || prior.evaluation.signal === 'retired') {
      continue;
    }
    const evaluated = evidence(budget, ruleId, prior.evaluation.severity, 'retired');
    transitions.push(advance(evaluated, null, prior, episodes));
  }
  return transitions;
}

function evidence(
  budget: BudgetBalance,
  ruleId: string,
  severity: AlertEvaluation['severity'],
  signal: AlertSignal,
): AlertEvaluation {
  return {
    service: budget.service,
    ruleId,
    objectiveVersion: budget.objective.version,
    budgetRevision: budget.revision,
    budgetFingerprint: budget.fingerprint,
    asOf: budget.asOf,
    signal,
    severity,
    short: null,
    long: null,
  };
}

function evaluateRule(budget: BudgetBalance, rule: Rule): AlertEvaluation {
  const contract = budget.objective;
  const short = budget.windows.find(window => window.id === rollingId(rule.shortMs))!;
  const long = budget.windows.find(window => window.id === rollingId(rule.longMs))!;
  let signal: AlertSignal = 'unknown';
  if (hasWindowData(short, contract) && hasWindowData(long, contract)) {
    if (burnCompare(short, contract, rule.threshold) >= 0 && burnCompare(long, contract, rule.threshold) >= 0) {
      signal = 'breaching';
    } else if (burnCompare(short, contract, rule.recovery) <= 0 && burnCompare(long, contract, rule.recovery) <= 0) {
      signal = 'healthy';
    } else {
      signal = 'intermediate';
    }
  }
  return { ...evidence(budget, rule.id, rule.severity, signal), short, long };
}

function advance(
  evaluation: AlertEvaluation,
  rule: Rule | null,
  prior: AlertStatus | undefined,
  episodes: ReadonlyMap<string, AlertEpisode>,
): AlertTransition {
  const existing = prior?.episodeId ? episodes.get(prior.episodeId)! : null;
  const sameVersion = prior?.evaluation.objectiveVersion === evaluation.objectiveVersion;
  const sameTick = prior?.evaluation.asOf === evaluation.asOf;
  const opening = evaluation.signal === 'breaching';
  const healthy = evaluation.signal === 'healthy';
  const oldOpenStreak = sameVersion ? prior!.openStreak : 0;
  const oldHealthyStreak = sameVersion ? prior!.healthyStreak : 0;
  const openStreak = opening ? increment(oldOpenStreak, sameTick) : 0;
  const healthyStreak = healthy ? increment(oldHealthyStreak, sameTick) : 0;
  let episode: AlertEpisode | null = null;
  let notice: AlertNotice | null = null;
  let episodeId = existing?.id ?? null;
  if (existing && (rule === null || healthyStreak >= rule.resolveAfter)) {
    episode = { ...existing, closed: evaluation };
    notice = buildNotice(episode, evaluation, 'resolved');
    episodeId = null;
  } else if (existing === null && rule && openStreak >= rule.openAfter) {
    const id = hash('budgetbeacon/alert-episode/v1', {
      service: evaluation.service,
      rule: evaluation.ruleId,
      openedBudget: evaluation.budgetFingerprint,
    });
    episode = {
      id,
      service: evaluation.service,
      ruleId: evaluation.ruleId,
      severity: evaluation.severity,
      opened: evaluation,
      closed: null,
    };
    notice = buildNotice(episode, evaluation, 'opened');
    episodeId = episode.id;
  }
  return {
    status: {
      service: evaluation.service,
      ruleId: evaluation.ruleId,
      evaluation,
      episodeId,
      openStreak,
      healthyStreak,
    },
    episode,
    notice,
  };
}

function increment(previous: number, sameTick: boolean): number {
  return sameTick ? Math.max(1, previous) : previous + 1;
}

function buildNotice(
  episode: AlertEpisode,
  evaluation: AlertEvaluation,
  transition: AlertNotice['transition'],
): AlertNotice {
  const id = hash('budgetbeacon/alert-notice/v1', { episode: episode.id, transition });
  return { id, episodeId: episode.id, transition, evidence: evaluation };
}
