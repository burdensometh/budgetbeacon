import type { Boundary } from '../core/faults.js';
import type { Clock } from '../core/time.js';
import type { AlertNotice, DeliveryAttempt, PendingNotice } from './model.js';

export interface TransportResult {
  status: number | null;
  detail: string | null;
}

export interface NoticeTransport {
  send(notice: AlertNotice): Promise<TransportResult>;
}

export class Webhook implements NoticeTransport {
  private readonly destination: URL;

  constructor(destination: string, private readonly timeoutMs: number) {
    this.destination = new URL(destination);
    if (!['https:', 'http:'].includes(this.destination.protocol) ||
        this.destination.username || this.destination.password || this.destination.hash) {
      throw new Error('notification URL must be HTTP(S) without credentials or fragment');
    }
  }

  async send(notice: AlertNotice): Promise<TransportResult> {
    try {
      const response = await fetch(this.destination, {
        method: 'POST',
        redirect: 'error',
        headers: {
          'content-type': 'application/json',
          'idempotency-key': notice.id,
        },
        body: JSON.stringify(notice),
        signal: AbortSignal.timeout(this.timeoutMs),
      });
      await response.body?.cancel().catch(() => undefined);
      return { status: response.status, detail: response.ok ? null : 'receiver returned non-success status' };
    } catch (error) {
      const name = error instanceof Error ? error.name : 'Error';
      return { status: null, detail: name === 'TimeoutError' ? 'delivery timed out' : 'receiver unavailable' };
    }
  }
}

export interface RetryPolicy {
  initialMs: number;
  maximumMs: number;
}

export async function deliver(
  row: PendingNotice,
  transport: NoticeTransport,
  clock: Clock,
  retry: RetryPolicy,
  boundary: Boundary,
): Promise<DeliveryAttempt> {
  const noticeId = row.notice.id;
  await boundary('alert.beforeSend', noticeId);
  let result: TransportResult;
  try {
    result = await transport.send(row.notice);
  } catch {
    result = { status: null, detail: 'receiver unavailable' };
  }
  await boundary('alert.afterSend', noticeId);
  const attempt = row.attempts + 1;
  const attemptedAt = Math.max(clock.now(), row.nextAt);
  const delivered = result.status !== null && result.status >= 200 && result.status < 300;
  const interval = Math.min(retry.maximumMs, retry.initialMs * 2 ** Math.min(50, attempt - 1));
  return {
    noticeId,
    attempt,
    attemptedAt,
    result: delivered ? 'delivered' : 'retry',
    status: result.status,
    detail: result.detail,
    nextAt: delivered ? null : attemptedAt + interval,
  };
}
