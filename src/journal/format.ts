import { invalid } from '../core/errors.js';
import { equal, hash } from '../core/identity.js';
import { timestamp } from '../core/time.js';
import { fields, integer, object } from '../core/validation.js';
import { digest, journalEvent } from './events.js';
import type { JournalEvent } from './events.js';

export const maxFrameBytes = 8 * 1024 * 1024;
export const journalDomain = 'budgetbeacon/journal/v1';
export const rawFrameDomain = 'budgetbeacon/raw-frame/v1';

export interface ChainHead {
  seq: number;
  at: number;
  digest: string | null;
}

export const genesis: Readonly<ChainHead> = { seq: 0, at: 0, digest: null };

export interface Frame {
  v: 1;
  seq: number;
  at: number;
  previous: string | null;
  event: JournalEvent;
  digest: string;
}

export function sealFrame(head: ChainHead, event: JournalEvent, at: number): Frame {
  if (at < head.at) {
    invalid('journal time cannot move backwards');
  }
  const unsigned = {
    v: 1 as const,
    seq: integer(head.seq + 1, 'journal seq', 1),
    at: timestamp(at, 'journal at'),
    previous: head.digest,
    event,
  };
  return { ...unsigned, digest: hash(journalDomain, unsigned) };
}

export function encodeFrame(frame: Frame): Buffer {
  const line = Buffer.from(JSON.stringify(frame) + '\n', 'utf8');
  if (line.length > maxFrameBytes) {
    invalid('entry exceeds the v1 journal frame size');
  }
  return line;
}

/**
 * Cheap integrity tag over the exact on-disk bytes of one newline-terminated frame. Unlike the
 * frame digest this never parses JSON, so cached prefixes can be re-proven on every read at the
 * cost of hashing raw bytes alone.
 */
export function rawFrameHash(line: Buffer): string {
  return hash(rawFrameDomain, line.toString('latin1'));
}

const decoder = new TextDecoder('utf-8', { fatal: true });

export function readFrame(line: Buffer, head: ChainHead): Frame {
  const data = object(JSON.parse(decoder.decode(line)) as unknown, 'journal entry');
  fields(data, ['v', 'seq', 'at', 'previous', 'event', 'digest'], 'journal entry');
  if (data.v !== 1) {
    invalid('unsupported journal version');
  }
  const seq = integer(data.seq, 'journal.seq', 1);
  const at = timestamp(data.at, 'journal.at');
  if (seq !== head.seq + 1 || data.previous !== head.digest || at < head.at) {
    invalid('journal entry breaks sequence, time or parent digest');
  }
  const identity = digest(data.digest, 'journal.digest');
  const { digest: _, ...unsigned } = data;
  if (hash(journalDomain, unsigned) !== identity) {
    invalid('journal checksum does not match the entry');
  }
  const event = journalEvent(data.event);
  if (!equal(event, data.event) || data.at !== at) {
    invalid('journal entry is not in canonical v1 value form');
  }
  return { v: 1, seq, at, previous: head.digest, event, digest: identity };
}
