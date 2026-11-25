import { BeaconError } from '../core/errors.js';
import type { Beacon } from './beacon.js';
import type { Config } from './config.js';

export interface BackgroundFailure {
  operation: 'evaluation' | 'delivery';
  service: string | null;
  error: unknown;
}

export function startScheduler(
  beacon: Beacon,
  config: Config,
  report: (failure: BackgroundFailure) => void,
): () => Promise<void> {
  const stops = [
    repeat(config.evaluation.intervalMs, async () => {
      for (const service of beacon.state.policy.services()) {
        try {
          await beacon.refresh(service);
        } catch (error) {
          if (error instanceof BeaconError && error.code === 'not_found') {
            continue;
          }
          report({ operation: 'evaluation', error, service });
        }
      }
    }),
    repeat(config.notify.url === null ? 0 : config.notify.intervalMs, async () => {
      try {
        await beacon.dispatch(50);
      } catch (error) {
        report({ operation: 'delivery', error, service: null });
      }
    }),
  ];
  return async () => {
    await Promise.all(stops.map(stop => stop()));
  };
}

function repeat(delay: number, run: () => Promise<void>): () => Promise<void> {
  let active: Promise<void> | undefined;
  const timer = delay === 0 ? undefined : setInterval(() => {
    if (!active) {
      active = run().finally(() => { active = undefined; });
    }
  }, delay);
  timer?.unref();
  return async () => {
    if (timer) {
      clearInterval(timer);
    }
    await active;
  };
}
