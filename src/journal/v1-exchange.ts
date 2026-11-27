import { open, readFile, stat } from 'node:fs/promises';
import type { BudgetBalance } from '../budget/model.js';
import { conflict, invalid } from '../core/errors.js';
import { equal } from '../core/identity.js';
import { ManualClock, timestamp } from '../core/time.js';
import { fields, id, list, object, string } from '../core/validation.js';
import { Beacon } from '../runtime/beacon.js';
import { publishFile } from './atomic-output.js';
import { journalEvent } from './events.js';
import type { JournalEvent } from './events.js';
import type { Frame } from './format.js';
import { inspect } from './store.js';

export type SeedFact = Exclude<JournalEvent, { kind: 'budget.published' | 'delivery.attempted' | 'change.issued' }>;

export interface BudgetCheckpoint {
  service: string;
  asOf: number;
  totals: {
    requests: string;
    errors: string;
    excludedRequests: string;
    excludedErrors: string;
    remainingMicros: string;
  };
}

export type ExchangeRecord =
  | { at: number; event: SeedFact }
  | { at: number; checkpoint: BudgetCheckpoint };

export interface Exchange {
  format: 'budgetbeacon.exchange';
  version: 1;
  records: ExchangeRecord[];
}

export const maxExchangeBytes = 32 * 1024 * 1024;
export const maxRecords = 20_000;

function digits(input: unknown, label: string, signed = false): string {
  const value = string(input, label, 80);
  const expression = signed ? /^(0|-?[1-9]\d*)$/ : /^(0|[1-9]\d*)$/;
  if (!expression.test(value)) {
    invalid(label + ' must be a canonical decimal integer string');
  }
  return value;
}

function checkpoint(value: unknown): BudgetCheckpoint {
  const data = object(value, 'checkpoint');
  fields(data, ['service', 'asOf', 'totals'], 'checkpoint');
  const totals = object(data.totals, 'checkpoint.totals');
  fields(totals, ['requests', 'errors', 'excludedRequests', 'excludedErrors', 'remainingMicros'], 'checkpoint.totals');
  return {
    service: id(data.service, 'checkpoint.service'),
    asOf: timestamp(data.asOf, 'checkpoint.asOf'),
    totals: {
      requests: digits(totals.requests, 'checkpoint.requests'),
      errors: digits(totals.errors, 'checkpoint.errors'),
      excludedRequests: digits(totals.excludedRequests, 'checkpoint.excludedRequests'),
      excludedErrors: digits(totals.excludedErrors, 'checkpoint.excludedErrors'),
      remainingMicros: digits(totals.remainingMicros, 'checkpoint.remainingMicros', true),
    },
  };
}

function seedFact(event: JournalEvent): SeedFact {
  if (event.kind === 'budget.published' || event.kind === 'change.issued' || event.kind === 'delivery.attempted') {
    invalid('v1 exchange accepts source, objective, incident, exclusion and observation facts');
  }
  return event;
}

/** Validate a portable seed fact, budget checkpoint or receipt-time envelope. */
export function exchangeRecord(input: unknown): ExchangeRecord {
  const row = object(input, 'exchange record');
  const at = timestamp(row.at, 'record.at');
  if (row.checkpoint !== undefined) {
    fields(row, ['at', 'checkpoint'], 'exchange record');
    const budget = checkpoint(row.checkpoint);
    if (budget.asOf > at) {
      invalid('budget checkpoint cannot be calculated before its evaluation time');
    }
    return { at, checkpoint: budget };
  }
  fields(row, ['at', 'event'], 'exchange record');
  const event = seedFact(journalEvent(row.event));
  return { at, event };
}

function record(input: unknown): ExchangeRecord {
  return exchangeRecord(input);
}

export function readExchange(input: unknown): Exchange {
  const data = object(input, 'exchange');
  fields(data, ['format', 'version', 'records'], 'exchange');
  if (data.format !== 'budgetbeacon.exchange' || data.version !== 1) {
    invalid('unsupported exchange format or version');
  }
  const records = list(data.records, 'records', maxRecords).map(record);
  if (records.length === 0 || !records.some(row => 'checkpoint' in row)) {
    invalid('v1 exchange requires records and at least one budget checkpoint');
  }
  for (let i = 1; i < records.length; i += 1) {
    if (records[i]!.at < records[i - 1]!.at) {
      invalid('exchange records must be in nondecreasing receipt-time order');
    }
  }
  return { format: 'budgetbeacon.exchange', version: 1, records };
}

export function summarizeBudget(budget: BudgetBalance): BudgetCheckpoint {
  const window = budget.windows.find(row => row.id === 'budget')!;
  return {
    service: budget.service,
    asOf: budget.asOf,
    totals: {
      requests: window.traffic.requests,
      errors: window.traffic.errors,
      excludedRequests: window.excluded.requests,
      excludedErrors: window.excluded.errors,
      remainingMicros: budget.balance.remainingMicros,
    },
  };
}

export interface ImportedExchange {
  entries: number;
  checkpoints: number;
  digest: string | null;
}

async function loadExchange(path: string): Promise<Exchange> {
  if ((await stat(path)).size > maxExchangeBytes) {
    invalid('v1 exchange exceeds the file size limit');
  }
  const bytes = await readFile(path);
  if (bytes.length > maxExchangeBytes) {
    invalid('v1 exchange exceeds the file size limit');
  }
  let json: unknown;
  try {
    json = JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(bytes)) as unknown;
  } catch {
    invalid('expected a UTF-8 JSON exchange file');
  }
  return readExchange(json);
}

export async function importExchange(input: string, destination: string): Promise<ImportedExchange> {
  const exchange = await loadExchange(input);
  const publication = {
    writerLock: true,
    existsMessage: 'v1 exchange import requires a new journal destination',
  };
  return publishFile(destination, publication, async scratch => {
    const clock = new ManualClock(exchange.records[0]!.at);
    const beacon = await Beacon.open({ journal: scratch, clock });
    let checkpoints = 0;
    let status: ReturnType<Beacon['status']>;
    try {
      for (const entry of exchange.records) {
        clock.set(entry.at);
        if ('event' in entry) {
          await beacon.importFact(entry.event, entry.at);
          continue;
        }
        const actual = await beacon.refresh(entry.checkpoint.service, entry.checkpoint.asOf);
        if (!equal(summarizeBudget(actual), entry.checkpoint)) {
          invalid('balance checkpoint differs at record ' + (beacon.status().seq));
        }
        checkpoints += 1;
      }
      status = beacon.status();
    } finally {
      await beacon.close();
    }
    return { entries: status.seq, checkpoints, digest: status.digest };
  });
}

function asExchangeRecord(frame: Frame): ExchangeRecord {
  const { event, at } = frame;
  if (event.kind === 'budget.published') {
    return { at, checkpoint: summarizeBudget(event.data) };
  }
  if (event.kind === 'change.issued' || event.kind === 'delivery.attempted') {
    invalid('exchange export is for measurement histories; use the v1 journal for delivery and gate histories');
  }
  return { at, event };
}

export async function exportExchange(journal: string, destination: string): Promise<{ entries: number }> {
  const records: ExchangeRecord[] = [];
  const report = await inspect(journal, frame => {
    if (records.length >= maxRecords) {
      invalid('journal exceeds v1 exchange record limit');
    }
    records.push(asExchangeRecord(frame));
  });
  if (report.tornBytes !== 0) {
    conflict('recover the journal tail before exporting the exchange');
  }
  const exchange = readExchange({ format: 'budgetbeacon.exchange', version: 1, records });
  const data = JSON.stringify(exchange, null, 2) + '\n';
  if (Buffer.byteLength(data) > maxExchangeBytes) {
    invalid('journal exceeds v1 exchange file size limit');
  }
  const publication = { writerLock: false, existsMessage: 'exchange output already exists' };
  return publishFile(destination, publication, async temporary => {
    const file = await open(temporary, 'wx', 0o600);
    try {
      await file.writeFile(data, 'utf8');
      await file.sync();
    } finally {
      await file.close();
    }
    return { entries: records.length };
  });
}
