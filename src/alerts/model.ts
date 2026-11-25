import { key } from '../core/identity.js';
import type { BurnWindow } from '../windows/model.js';

export type AlertSignal = 'breaching' | 'healthy' | 'intermediate' | 'unknown' | 'retired';

export interface AlertEvaluation {
  service: string;
  ruleId: string;
  objectiveVersion: number;
  budgetRevision: number;
  budgetFingerprint: string;
  asOf: number;
  signal: AlertSignal;
  severity: 'warning' | 'critical';
  short: BurnWindow | null;
  long: BurnWindow | null;
}

export interface AlertStatus {
  service: string;
  ruleId: string;
  evaluation: AlertEvaluation;
  episodeId: string | null;
  openStreak: number;
  healthyStreak: number;
}

export interface AlertEpisode {
  id: string;
  service: string;
  ruleId: string;
  severity: AlertEvaluation['severity'];
  opened: AlertEvaluation;
  closed: AlertEvaluation | null;
}

export interface AlertNotice {
  id: string;
  episodeId: string;
  transition: 'opened' | 'resolved';
  evidence: AlertEvaluation;
}

export interface DeliveryAttempt {
  noticeId: string;
  attempt: number;
  attemptedAt: number;
  result: 'delivered' | 'retry';
  status: number | null;
  detail: string | null;
  nextAt: number | null;
}

export interface PendingNotice {
  notice: AlertNotice;
  attempts: number;
  nextAt: number;
}

export function alertKey(service: string, ruleId: string): string {
  return key(service, ruleId);
}
