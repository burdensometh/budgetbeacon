import { conflict, missing } from '../core/errors.js';
import { compareText } from '../core/identity.js';
import type { BudgetBalance } from '../budget/model.js';
import { evaluateAlerts } from './evaluate.js';
import type { AlertEpisode, AlertNotice, AlertStatus, DeliveryAttempt, PendingNotice } from './model.js';

export interface NoticeView {
  notice: AlertNotice;
  attempts: DeliveryAttempt[];
}

export class AlertLedger {
  private serviceStatus = new Map<string, Map<string, AlertStatus>>();
  private episodes = new Map<string, AlertEpisode>();
  private notices = new Map<string, AlertNotice>();
  private attempts = new Map<string, DeliveryAttempt[]>();
  private pending = new Map<string, PendingNotice>();
  private blockedByOpen = new Map<string, string>();

  evaluate(budget: BudgetBalance): void {
    const status = this.serviceStatus.get(budget.service) ?? new Map<string, AlertStatus>();
    this.serviceStatus.set(budget.service, status);
    for (const transition of evaluateAlerts(budget, status, this.episodes)) {
      status.set(transition.status.ruleId, transition.status);
      if (transition.episode) {
        this.episodes.set(transition.episode.id, transition.episode);
      }
      if (transition.notice) {
        this.recordNotice(transition.notice, budget.publishedAt);
      }
    }
  }

  private recordNotice(notice: AlertNotice, at: number): void {
    if (this.notices.has(notice.id)) {
      conflict('alert notification repeated in budget history');
    }
    this.notices.set(notice.id, notice);
    this.pending.set(notice.id, { notice, attempts: 0, nextAt: at });
    if (notice.transition === 'opened') {
      this.blockedByOpen.set(notice.episodeId, notice.id);
    }
  }

  status(service: string): AlertStatus[] {
    return Array.from(this.serviceStatus.get(service)?.values() ?? []).sort((a, b) => compareText(a.ruleId, b.ruleId));
  }

  episode(service: string, id: string): AlertEpisode {
    const row = this.episodes.get(id);
    if (!row || row.service !== service) {
      missing('alert episode does not exist for ' + service);
    }
    return row;
  }

  episodesFor(service: string, limit: number): AlertEpisode[] {
    return Array.from(this.episodes.values())
      .filter(row => row.service === service)
      .reverse()
      .slice(0, limit);
  }

  activeCritical(service: string): string[] {
    return this.status(service).flatMap(status => {
      if (status.episodeId === null) {
        return [];
      }
      const episode = this.episode(service, status.episodeId);
      return status.evaluation.severity === 'critical' || episode.severity === 'critical' ? [episode.id] : [];
    }).sort(compareText);
  }

  due(now: number, limit: number): PendingNotice[] {
    return Array.from(this.pending.values())
      .filter(row => row.nextAt <= now && (
        row.notice.transition === 'opened' || !this.blockedByOpen.has(row.notice.episodeId)
      ))
      .sort((a, b) => a.nextAt - b.nextAt || compareText(a.notice.id, b.notice.id))
      .slice(0, limit);
  }

  recordAttempt(attempt: DeliveryAttempt): void {
    const current = this.pending.get(attempt.noticeId);
    if (!current || current.attempts + 1 !== attempt.attempt || current.nextAt > attempt.attemptedAt) {
      conflict('receipt does not extend outbox attempts');
    }
    const previous = this.attempts.get(attempt.noticeId) ?? [];
    previous.push(attempt);
    this.attempts.set(attempt.noticeId, previous);
    if (attempt.result === 'delivered') {
      this.pending.delete(attempt.noticeId);
      if (current.notice.transition === 'opened') {
        this.blockedByOpen.delete(current.notice.episodeId);
      }
    } else {
      this.pending.set(attempt.noticeId, {
        ...current,
        attempts: attempt.attempt,
        nextAt: attempt.nextAt!,
      });
    }
  }

  notice(noticeId: string): NoticeView {
    const notice = this.notices.get(noticeId);
    if (!notice) {
      missing('notification does not exist');
    }
    return { notice, attempts: [...(this.attempts.get(noticeId) ?? [])] };
  }

  outbox(service?: string): PendingNotice[] {
    return Array.from(this.pending.values()).filter(row => service === undefined || service === row.notice.evidence.service);
  }

  snapshot(): AlertSnapshot {
    return {
      serviceStatus: structuredClone(this.serviceStatus),
      episodes: structuredClone(this.episodes),
      notices: structuredClone(this.notices),
      attempts: structuredClone(this.attempts),
      pending: structuredClone(this.pending),
      blockedByOpen: new Map(this.blockedByOpen),
    };
  }

  static restore(snapshot: AlertSnapshot): AlertLedger {
    const ledger = new AlertLedger();
    ledger.serviceStatus = structuredClone(snapshot.serviceStatus);
    ledger.episodes = structuredClone(snapshot.episodes);
    ledger.notices = structuredClone(snapshot.notices);
    ledger.attempts = structuredClone(snapshot.attempts);
    ledger.pending = structuredClone(snapshot.pending);
    ledger.blockedByOpen = new Map(snapshot.blockedByOpen);
    return ledger;
  }
}

export interface AlertSnapshot {
  serviceStatus: Map<string, Map<string, AlertStatus>>;
  episodes: Map<string, AlertEpisode>;
  notices: Map<string, AlertNotice>;
  attempts: Map<string, DeliveryAttempt[]>;
  pending: Map<string, PendingNotice>;
  blockedByOpen: Map<string, string>;
}
