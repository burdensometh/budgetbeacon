import { open, readFile, stat } from 'node:fs/promises';
import { conflict, invalid } from '../core/errors.js';
import { equal } from '../core/identity.js';
import { ManualClock, timestamp } from '../core/time.js';
import { fields, list, object } from '../core/validation.js';
import { Projection } from '../runtime/projection.js';
import { publishFile } from './atomic-output.js';
import { journalEvent } from './events.js';
import type { JournalEvent } from './events.js';
import type { Frame } from './format.js';
import { inspect } from './store.js';
import {
  exchangeRecord,
  maxExchangeBytes,
  maxRecords,
  summarizeBudget,
  type BudgetCheckpoint,
} from './v1-exchange.js';
import { Beacon } from '../runtime/beacon.js';

/**
 * The v2 exchange is a full handoff. Where v1 carries only the measurement
 * history plus balance checkpoints, v2 additionally carries the alert delivery
 * receipts and the deployment change receipts so a destination restores the
 * complete operational state, not just the arithmetic.
 */

export type HandoffEvent = Exclude<JournalEvent, { kind: 'budget.published' }>;

export type ExchangeRecordV2 =
  | { at: number; event: HandoffEvent }
  | { at: number; checkpoint: BudgetCheckpoint };

export interface ExchangeV2 {
  format: 'budgetbeacon.exchange';
  version: 2;
  records: ExchangeRecordV2[];
}

function recordV2(input: unknown): ExchangeRecordV2 {
  const row = object(input, 'exchange record');
  // Checkpoint envelopes are identical to the v1 measurement records.
  if (row.checkpoint !== undefined) {
    return exchangeRecord(input);
  }
  fields(row, ['at', 'event'], 'exchange record');
  const at = timestamp(row.at, 'record.at');
  const event = journalEvent(row.event);
  if (event.kind === 'budget.published') {
    invalid('v2 exchange explains balances with checkpoints, not budget frames');
  }
  return { at, event };
}

/**
 * Walk the records in order with a real projection so every delivery and
 * change receipt can be checked against the state its preceding records
 * produce. A handoff whose references do not line up is rejected wholesale;
 * import never publishes a partial target state.
 */
function validateHandoff(records: ExchangeRecordV2[]): void {
  const projection = new Projection();
  let seq = 0;
  records.forEach((row, index) => {
    seq = index + 1;
    if ('checkpoint' in row) {
      // Replay the checkpoint as the exact budget frame the destination would
      // append, so basedOn, fingerprints and derived alert notices line up with
      // a real import before any file is written.
      const budget = projection.applyCheckpoint(row.checkpoint.service, row.checkpoint.asOf, row.at, seq);
      if (!equal(summarizeBudget(budget), row.checkpoint)) {
        invalid('balance checkpoint differs at record ' + seq);
      }
      return;
    }
    const frame: Frame = {
      v: 1,
      seq,
      at: row.at,
      previous: null,
      event: row.event,
      digest: '0'.repeat(64),
    };
    // Projection.apply enforces delivery/change ordering and evidence links.
    // Digest/chain checks belong to the journal layer and are irrelevant here.
    projection.apply(frame);
  });
}

export function readExchangeV2(input: unknown): ExchangeV2 {
  const data = object(input, 'exchange');
  fields(data, ['format', 'version', 'records'], 'exchange');
  if (data.format !== 'budgetbeacon.exchange' || data.version !== 2) {
    invalid('unsupported exchange format or version');
  }
  const records = list(data.records, 'records', maxRecords).map(recordV2);
  if (records.length === 0 || !records.some(row => 'checkpoint' in row)) {
    invalid('v2 exchange requires records and at least one budget checkpoint');
  }
  for (let i = 1; i < records.length; i += 1) {
    if (records[i]!.at < records[i - 1]!.at) {
      invalid('exchange records must be in nondecreasing receipt-time order');
    }
  }
  validateHandoff(records);
  return { format: 'budgetbeacon.exchange', version: 2, records };
}

export interface ImportedExchangeV2 {
  entries: number;
  checkpoints: number;
  deliveries: number;
  changes: number;
  digest: string | null;
}

async function loadExchangeV2(path: string): Promise<ExchangeV2> {
  if ((await stat(path)).size > maxExchangeBytes) {
    invalid('v2 exchange exceeds the file size limit');
  }
  const bytes = await readFile(path);
  if (bytes.length > maxExchangeBytes) {
    invalid('v2 exchange exceeds the file size limit');
  }
  let json: unknown;
  try {
    json = JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(bytes)) as unknown;
  } catch {
    invalid('expected a UTF-8 JSON exchange file');
  }
  return readExchangeV2(json);
}

export async function importExchangeV2(input: string, destination: string): Promise<ImportedExchangeV2> {
  const exchange = await loadExchangeV2(input);
  const publication = {
    writerLock: true,
    existsMessage: 'v2 exchange import requires a new journal destination',
  };
  return publishFile(destination, publication, async scratch => {
    const clock = new ManualClock(exchange.records[0]!.at);
    const beacon = await Beacon.open({ journal: scratch, clock });
    let checkpoints = 0;
    let deliveries = 0;
    let changes = 0;
    let status: ReturnType<Beacon['status']>;
    try {
      for (const entry of exchange.records) {
        clock.set(entry.at);
        if ('checkpoint' in entry) {
          // Recompute the balance from the imported facts before publishing so
          // the destination journal proves every checkpoint rather than trusting it.
          const actual = await beacon.refresh(entry.checkpoint.service, entry.checkpoint.asOf);
          if (!equal(summarizeBudget(actual), entry.checkpoint)) {
            invalid('balance checkpoint differs at record ' + (beacon.status().seq + 1));
          }
          checkpoints += 1;
          continue;
        }
        await beacon.importJournalEvent(entry.event, entry.at);
        if (entry.event.kind === 'delivery.attempted') {
          deliveries += 1;
        } else if (entry.event.kind === 'change.issued') {
          changes += 1;
        }
      }
      status = beacon.status();
    } finally {
      await beacon.close();
    }
    return {
      entries: status.seq,
      checkpoints,
      deliveries,
      changes,
      digest: status.digest,
    };
  });
}

function asV2Record(frame: Frame): ExchangeRecordV2 {
  const { event, at } = frame;
  if (event.kind === 'budget.published') {
    return { at, checkpoint: summarizeBudget(event.data) };
  }
  return { at, event };
}

export async function exportExchangeV2(journal: string, destination: string): Promise<{
  entries: number;
  deliveries: number;
  changes: number;
}> {
  const records: ExchangeRecordV2[] = [];
  let deliveries = 0;
  let changes = 0;
  const report = await inspect(journal, frame => {
    if (records.length >= maxRecords) {
      invalid('journal exceeds v2 exchange record limit');
    }
    records.push(asV2Record(frame));
    if (frame.event.kind === 'delivery.attempted') {
      deliveries += 1;
    } else if (frame.event.kind === 'change.issued') {
      changes += 1;
    }
  });
  if (report.tornBytes !== 0) {
    conflict('recover the journal tail before exporting the exchange');
  }
  // Round-trip through the strict v2 reader, which replays every record and
  // re-checks each delivery and change receipt against its evidence.
  const exchange = readExchangeV2({ format: 'budgetbeacon.exchange', version: 2, records });
  const data = JSON.stringify(exchange, null, 2) + '\n';
  if (Buffer.byteLength(data) > maxExchangeBytes) {
    invalid('journal exceeds v2 exchange file size limit');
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
    return { entries: records.length, deliveries, changes };
  });
}
