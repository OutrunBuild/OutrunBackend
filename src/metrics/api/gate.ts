// Data-readiness gate for the Metrics API: every configured chain has finished
// backfill and the worker heartbeat is fresh with a healthy note. Semantics
// mirror OutrunDapp's backfillComplete/heartbeatFresh so API mode and the
// local direct-Postgres fallback agree on when derived data is readable.
import type { Logger } from 'pino';

import { logger as defaultLogger } from '../../logger.ts';
import { type QueryExecutor, QueryTimeoutError, QueryAbortedError } from './query-executor.ts';

export class GateNotReadyError extends Error {
  constructor(message = 'derived metrics data is not ready') {
    super(message);
    this.name = 'GateNotReadyError';
  }
}

export class GateReadError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'GateReadError';
  }
}

export type GateDeps = {
  db: QueryExecutor;
  chainIds: readonly number[];
  staleMs: number;
  ttlMs: number;
  now?: () => number;
  logger?: Logger;
};

export type MetricsGate = {
  assertReady(deadlineAt: number, isAborted: () => boolean): Promise<void>;
  /** Drop any cached answer; used only by tests / future invalidation hooks. */
  clear(): void;
};

type GateCache = { at: number; value: boolean };

function parseWorkerNote(note: unknown): boolean {
  if (note === null) return true;
  if (typeof note !== 'string') return false;
  let parsed: unknown;
  try {
    parsed = JSON.parse(note);
  } catch {
    return false;
  }
  if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) return false;
  return (parsed as { ok?: unknown }).ok !== false;
}

function asBeatAtIso(value: unknown): string | null {
  if (value instanceof Date) {
    return Number.isNaN(value.getTime()) ? null : value.toISOString();
  }
  if (typeof value === 'string') {
    const ms = Date.parse(value);
    return Number.isNaN(ms) ? null : new Date(ms).toISOString();
  }
  return null;
}

export function createMetricsGate(deps: GateDeps): MetricsGate {
  const now = deps.now ?? Date.now;
  const log = deps.logger ?? defaultLogger;
  const expectedChains = [...deps.chainIds];
  let cache: GateCache | null = null;
  let inflight: Promise<boolean> | null = null;

  async function evaluate(deadlineAt: number, isAborted: () => boolean): Promise<boolean> {
    if (isAborted()) throw new GateReadError('request aborted');
    const sync = await deps.db.query(
      'SELECT chain_id, backfill_done FROM sync_state',
      [],
      deadlineAt,
      isAborted,
    );
    const done = new Map<number, boolean>();
    for (const row of sync.rows) {
      const chainId = typeof row.chain_id === 'number' ? row.chain_id : null;
      if (chainId !== null) done.set(chainId, row.backfill_done === true);
    }
    if (!expectedChains.every((chainId) => done.get(chainId) === true)) return false;
    if (isAborted()) throw new GateReadError('request aborted');
    const heartbeat = await deps.db.query(
      "SELECT beat_at, note FROM service_heartbeat WHERE id = 'worker' ORDER BY beat_at DESC LIMIT 1",
      [],
      deadlineAt,
      isAborted,
    );
    const row = heartbeat.rows[0];
    const beatAt = asBeatAtIso(row?.beat_at);
    if (beatAt === null) return false;
    if (!parseWorkerNote(row?.note)) return false;
    const current = now();
    const ageMs = current - Date.parse(beatAt);
    return Number.isFinite(ageMs) && ageMs <= deps.staleMs;
  }

  return {
    clear() {
      cache = null;
      inflight = null;
    },
    async assertReady(deadlineAt: number, isAborted: () => boolean) {
      const current = now();
      if (cache !== null && current >= cache.at && current - cache.at < deps.ttlMs) {
        if (cache.value) return;
        throw new GateNotReadyError();
      }
      if (inflight === null) {
        const loading = evaluate(deadlineAt, isAborted);
        inflight = loading;
        const clear = (): void => {
          if (inflight === loading) inflight = null;
        };
        void loading.then(clear, clear);
      }
      let ready: boolean;
      try {
        ready = await inflight;
      } catch (error) {
        if (
          error instanceof GateReadError ||
          error instanceof QueryTimeoutError ||
          error instanceof QueryAbortedError
        ) {
          throw error;
        }
        log.warn(
          { error: error instanceof Error ? error.name : 'gate read failed' },
          'gate read failed',
        );
        throw new GateReadError('gate read failed');
      }
      cache = { at: now(), value: ready };
      if (!ready) throw new GateNotReadyError();
    },
  };
}
