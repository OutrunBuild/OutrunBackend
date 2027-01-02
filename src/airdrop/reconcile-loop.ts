import type { Logger } from 'pino';

import { errorMessageOf } from '../redact.ts';
import { AirdropConfigError } from './config.ts';

function parseNonNegativeIntegerEnv(
  value: string | undefined,
  name: string,
  fallback: number,
): number {
  const trimmed = value?.trim();
  if (trimmed === undefined || trimmed === '') return fallback;
  if (!/^[0-9]+$/.test(trimmed)) {
    throw new AirdropConfigError(`${name} must be a non-negative integer`);
  }
  const parsed = Number(trimmed);
  if (!Number.isSafeInteger(parsed)) {
    throw new AirdropConfigError(`${name} must be a non-negative integer`);
  }
  return parsed;
}

export function parseReconcileIntervalMs(env: Record<string, string | undefined>): number | null {
  const intervalMs = parseNonNegativeIntegerEnv(
    env.AIRDROP_RECONCILE_INTERVAL_MS,
    'AIRDROP_RECONCILE_INTERVAL_MS',
    60_000,
  );
  return intervalMs === 0 ? null : intervalMs;
}

interface ReconcileLoop {
  stop(): Promise<void>;
}

export function startReconcileLoop(options: {
  run: () => Promise<void>;
  intervalMs: number | null;
  log?: Logger | undefined;
  runImmediately?: boolean | undefined;
}): ReconcileLoop {
  const { run, intervalMs, log } = options;
  let timer: NodeJS.Timeout | null = null;
  let inFlight: Promise<void> | null = null;
  let stopped = false;

  const scheduleNext = (): void => {
    if (stopped || intervalMs === null || !Number.isFinite(intervalMs) || intervalMs <= 0) return;
    if (timer !== null) return;
    timer = setTimeout(() => {
      timer = null;
      tick();
    }, intervalMs);
    timer.unref?.();
  };

  const tick = (): void => {
    if (stopped) return;
    if (inFlight !== null) {
      scheduleNext();
      return;
    }
    const round = (async () => {
      try {
        await run();
      } catch (error) {
        log?.warn({ error: errorMessageOf(error) }, 'claim reconcile round failed');
      }
    })();
    inFlight = round;
    void round.then(() => {
      if (inFlight === round) inFlight = null;
      scheduleNext();
    });
  };

  if (options.runImmediately === false) scheduleNext();
  else tick();

  return {
    async stop() {
      stopped = true;
      if (timer !== null) {
        clearTimeout(timer);
        timer = null;
      }
      if (inFlight !== null) await inFlight;
    },
  };
}
