#!/usr/bin/env node
import { resolve } from 'node:path';
import process from 'node:process';
import { Webhook } from './alerts/delivery.js';
import { reconcile } from './budget/reconcile.js';
import { BeaconError, invalid } from './core/errors.js';
import { id, integerText } from './core/validation.js';
import { listen } from './http/server.js';
import { ingestFile } from './ingest/file.js';
import { restoreJournal, snapshotJournal } from './journal/archive.js';
import { releaseStaleLock } from './journal/lock.js';
import { traceDetail } from './journal/trace-detail.js';
import { exportExchange, importExchange } from './journal/v1-exchange.js';
import { exportExchangeV2, importExchangeV2 } from './journal/v2-exchange.js';
import { Beacon } from './runtime/beacon.js';
import { loadConfig } from './runtime/config.js';
import type { Config } from './runtime/config.js';
import { gateProof } from './runtime/gate-proof.js';
import { replay } from './runtime/replay.js';
import { startScheduler } from './runtime/scheduler.js';
import type { BackgroundFailure } from './runtime/scheduler.js';
import { auditWindow } from './windows/audit.js';

const use = [
  'budgetbeacon serve [--config path]',
  'budgetbeacon trace [--config path] [--through seq] [--service id] [--after seq] [--limit n]',
  'budgetbeacon entry --seq n [--config path]',
  'budgetbeacon verify [--config path]',
  'budgetbeacon balance --service id [--config path] [--revision n]',
  'budgetbeacon decision --id changeId [--config path]',
  'budgetbeacon reconcile --service id --from n [--to n] [--config path]',
  'budgetbeacon audit-window --service id --window id [--revision n] [--after n] [--limit n] [--config path]',
  'budgetbeacon import-v1 --input path [--config path]',
  'budgetbeacon export-v1 --output path [--config path]',
  'budgetbeacon import-v2 --input path [--config path]',
  'budgetbeacon export-v2 --output path [--config path]',
  'budgetbeacon snapshot --output path [--through seq] [--config path]',
  'budgetbeacon restore --input path [--config path]',
  'budgetbeacon ingest-file --input path [--batch-size n] [--config path]',
  'budgetbeacon recover-lock [--config path]',
].join('\n');

class Options {
  private readonly values = new Map<string, string>();
  private readonly used = new Set<string>();

  constructor(args: string[]) {
    for (let index = 0; index < args.length; index += 2) {
      const option = args[index]!;
      const value = args[index + 1];
      if (!/^--[a-z][a-z-]*$/.test(option) || !value || value.startsWith('--')) {
        invalid('expected --option value');
      }
      const key = option.slice(2);
      if (this.values.has(key)) {
        invalid('duplicate option --' + key);
      }
      this.values.set(key, value);
    }
  }

  get(name: string): string | undefined {
    this.used.add(name);
    return this.values.get(name);
  }

  require(name: string): string {
    const value = this.get(name);
    if (value === undefined) {
      invalid('missing option --' + name);
    }
    return value;
  }

  int(name: string, minimum = 1, maximum = Number.MAX_SAFE_INTEGER): number | undefined {
    const value = this.get(name);
    if (value === undefined) {
      return undefined;
    }
    return integerText(value, '--' + name, minimum, maximum);
  }

  requireInt(name: string): number {
    this.require(name);
    return this.int(name)!;
  }

  service(): string {
    return id(this.require('service'), 'service');
  }

  done(): void {
    for (const key of this.values.keys()) {
      if (!this.used.has(key)) {
        invalid('unknown option --' + key);
      }
    }
  }
}

function print(value: unknown): void {
  process.stdout.write(JSON.stringify(value, null, 2) + '\n');
}

function log(details: Record<string, unknown>): void {
  process.stderr.write(JSON.stringify(details) + '\n');
}

function errorFields(error: unknown): { code: string; message: string } {
  return {
    code: error instanceof BeaconError ? error.code : 'error',
    message: error instanceof Error ? error.message : String(error),
  };
}

function serviceFailure(failure: BackgroundFailure): void {
  log({ task: failure.operation, service: failure.service, ...errorFields(failure.error) });
}

async function serve(config: Config): Promise<void> {
  const journal = config.storage.journal;
  const transport = config.notify.url === null ? undefined : new Webhook(config.notify.url, config.notify.timeoutMs);
  const beacon = await Beacon.open({
    journal,
    transport,
    retry: config.notify.retry,
    futureToleranceMs: config.ingest.futureToleranceMs,
  });
  try {
    const server = await listen(beacon, {
      journal,
      ...config.http,
      report: error => log({ task: 'http', ...errorFields(error) }),
    });
    const stop = startScheduler(beacon, config, serviceFailure);
    try {
      process.stdout.write(JSON.stringify({ listening: server.origin, journal: beacon.status() }) + '\n');
      await new Promise<void>(resolveSignal => {
        const close = (): void => {
          process.off('SIGINT', close);
          process.off('SIGTERM', close);
          resolveSignal();
        };
        process.once('SIGINT', close);
        process.once('SIGTERM', close);
      });
    } finally {
      await Promise.all([server.close(), stop()]);
    }
  } finally {
    await beacon.close();
  }
}

async function completeReplay(path: string) {
  const result = await replay(path, { limit: 0, after: 0 });
  if (result.journal.tornBytes !== 0) {
    throw new BeaconError('journal_torn_tail', 'journal has an unterminated tail; reopen with the exclusive writer', 409);
  }
  return result;
}

async function run(args: string[]): Promise<void> {
  const command = args.shift();
  if (command === undefined || command === 'help' || command === '--help') {
    process.stdout.write(use + '\n');
    return;
  }
  const options = new Options(args);
  const config = await loadConfig(options.get('config'));
  const journal = config.storage.journal;
  switch (command) {
    case 'serve':
      options.done();
      await serve(config);
      break;
    case 'verify': {
      options.done();
      const report = await completeReplay(journal);
      print({ version: 1, ...report.journal });
      break;
    }
    case 'trace': {
      const service = options.get('service');
      const selection = {
        service: service === undefined ? undefined : id(service, 'service'),
        through: options.int('through'),
        after: options.int('after', 0) ?? 0,
        limit: options.int('limit', 1, 1_000) ?? 100,
      };
      options.done();
      const report = await replay(journal, selection);
      print({ journal: report.journal, trace: report.trace });
      break;
    }
    case 'entry': {
      const sequence = options.requireInt('seq');
      options.done();
      print(await traceDetail(journal, sequence));
      break;
    }
    case 'decision': {
      const identity = id(options.require('id'), 'change ID');
      options.done();
      const { projection } = await completeReplay(journal);
      const receipt = projection.gate.get(identity);
      print({ receipt, proof: await gateProof(journal, receipt) });
      break;
    }
    case 'balance': {
      const service = options.service();
      const revision = options.int('revision');
      options.done();
      const { projection } = await completeReplay(journal);
      print(projection.budgets.require(service, revision));
      break;
    }
    case 'reconcile': {
      const service = options.service();
      const from = options.requireInt('from');
      const to = options.int('to');
      options.done();
      const { projection } = await completeReplay(journal);
      print(reconcile(projection.budgets.require(service, from), projection.budgets.require(service, to)));
      break;
    }
    case 'audit-window': {
      const service = options.service();
      const key = id(options.require('window'), 'window');
      const revision = options.int('revision');
      const after = options.int('after', 0) ?? 0;
      const limit = options.int('limit', 1, 1_000) ?? 100;
      options.done();
      const { projection } = await completeReplay(journal);
      const budget = projection.budgets.require(service, revision);
      const archive = await replay(journal, { through: budget.basedOn, limit: 0, after: 0 });
      const inputs = archive.projection;
      print(auditWindow(budget, inputs.ingest, inputs.policy.exclusions(service), key, after, limit));
      break;
    }
    case 'import-v1': {
      const input = resolve(options.require('input'));
      options.done();
      print(await importExchange(input, journal));
      break;
    }
    case 'export-v1': {
      const output = resolve(options.require('output'));
      options.done();
      await completeReplay(journal);
      print(await exportExchange(journal, output));
      break;
    }
    case 'import-v2': {
      const input = resolve(options.require('input'));
      options.done();
      print(await importExchangeV2(input, journal));
      break;
    }
    case 'export-v2': {
      const output = resolve(options.require('output'));
      options.done();
      await completeReplay(journal);
      print(await exportExchangeV2(journal, output));
      break;
    }
    case 'snapshot': {
      const output = resolve(options.require('output'));
      const through = options.int('through');
      options.done();
      print(await snapshotJournal(journal, output, through));
      break;
    }
    case 'restore': {
      const input = resolve(options.require('input'));
      options.done();
      print(await restoreJournal(input, journal));
      break;
    }
    case 'ingest-file': {
      const input = resolve(options.require('input'));
      const batchSize = options.int('batch-size', 1, 5_000) ?? 1_000;
      options.done();
      const beacon = await Beacon.open({ journal, futureToleranceMs: config.ingest.futureToleranceMs });
      try {
        print(await ingestFile(beacon, input, batchSize));
      } finally {
        await beacon.close();
      }
      break;
    }
    case 'recover-lock':
      options.done();
      print({ released: await releaseStaleLock(journal + '.lock') });
      break;
    default:
      invalid('unknown command ' + command + '\n' + use);
  }
}

await run(process.argv.slice(2)).catch((error: unknown) => {
  log(errorFields(error));
  process.exitCode = error instanceof BeaconError && error.status < 500 ? 2 : 1;
});
