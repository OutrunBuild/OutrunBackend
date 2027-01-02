import { pino } from 'pino';
import { describe, expect, it } from 'vitest';

import { createMetricsGate, GateNotReadyError, GateReadError } from '../../src/metrics/api/gate.ts';
import { type QueryExecutor, QueryTimeoutError } from '../../src/metrics/api/query-executor.ts';

const silent = pino({ level: 'silent' });
const CHAINS = [421614, 84532, 11155111];
const NOW = 2_000_000_000_000;

type Responder = (text: string) => Promise<{ rows: readonly Record<string, unknown>[] }>;

function executor(responder: Responder): { db: QueryExecutor; calls: string[] } {
  const calls: string[] = [];
  return {
    calls,
    db: {
      async query(text, _values, _deadlineAt, isAborted) {
        calls.push(text);
        if (isAborted()) throw new QueryTimeoutError('aborted');
        return responder(text);
      },
    },
  };
}

function healthySync(): { rows: readonly Record<string, unknown>[] } {
  return {
    rows: CHAINS.map((chainId) => ({ chain_id: chainId, backfill_done: true })),
  };
}

function heartbeat(
  note: unknown,
  beatAtMs = NOW - 60_000,
): { rows: readonly Record<string, unknown>[] } {
  return {
    rows: [{ beat_at: new Date(beatAtMs).toISOString(), note }],
  };
}

describe('metrics api gate', () => {
  it('requires every configured chain and a fresh healthy worker heartbeat', async () => {
    const { db } = executor(async (text) => {
      if (text.includes('FROM sync_state')) return healthySync();
      return heartbeat('{"ok":true,"reason":null,"lanes":{}}');
    });
    const gate = createMetricsGate({
      db,
      chainIds: CHAINS,
      staleMs: 3_600_000,
      ttlMs: 30_000,
      now: () => NOW,
      logger: silent,
    });
    await expect(gate.assertReady(NOW + 5_000, () => false)).resolves.toBeUndefined();
  });

  it('accepts a null note and a future beat time', async () => {
    const { db } = executor(async (text) => {
      if (text.includes('FROM sync_state')) return healthySync();
      return heartbeat(null, NOW + 5_000);
    });
    const gate = createMetricsGate({
      db,
      chainIds: CHAINS,
      staleMs: 3_600_000,
      ttlMs: 30_000,
      now: () => NOW,
      logger: silent,
    });
    await expect(gate.assertReady(NOW + 5_000, () => false)).resolves.toBeUndefined();
  });

  it.each([
    ['malformed string', 'not-json'],
    ['scalar json', '123'],
    ['array json', '[]'],
    ['json null', 'null'],
    ['failed note', '{"ok":false,"reason":"price","lanes":{}}'],
    ['missing note column', undefined],
  ])('rejects a %s heartbeat note', async (_label, note) => {
    const { db } = executor(async (text) => {
      if (text.includes('FROM sync_state')) return healthySync();
      return heartbeat(note);
    });
    const gate = createMetricsGate({
      db,
      chainIds: CHAINS,
      staleMs: 3_600_000,
      ttlMs: 30_000,
      now: () => NOW,
      logger: silent,
    });
    await expect(gate.assertReady(NOW + 5_000, () => false)).rejects.toBeInstanceOf(
      GateNotReadyError,
    );
  });

  it('rejects incomplete backfill, stale beats, and missing heartbeat rows', async () => {
    const cases: Responder[] = [
      async (text) =>
        text.includes('FROM sync_state')
          ? { rows: [{ chain_id: CHAINS[0], backfill_done: true }] }
          : heartbeat('{"ok":true}'),
      async (text) =>
        text.includes('FROM sync_state')
          ? {
              rows: [
                { ...healthySync().rows[0], backfill_done: false },
                ...healthySync().rows.slice(1),
              ],
            }
          : heartbeat('{"ok":true}'),
      async (text) =>
        text.includes('FROM sync_state')
          ? healthySync()
          : heartbeat('{"ok":true}', NOW - 3_600_001),
      async (text) => (text.includes('FROM sync_state') ? healthySync() : { rows: [] }),
    ];
    for (const responder of cases) {
      const { db } = executor(responder);
      const gate = createMetricsGate({
        db,
        chainIds: CHAINS,
        staleMs: 3_600_000,
        ttlMs: 30_000,
        now: () => NOW,
        logger: silent,
      });
      await expect(gate.assertReady(NOW + 5_000, () => false)).rejects.toBeInstanceOf(
        GateNotReadyError,
      );
    }
  });

  it('caches the gate answer for the TTL and respects clock step-backs', async () => {
    let current = NOW;
    const { db, calls } = executor(async (text) => {
      if (text.includes('FROM sync_state')) return healthySync();
      return heartbeat('{"ok":true}');
    });
    const gate = createMetricsGate({
      db,
      chainIds: CHAINS,
      staleMs: 3_600_000,
      ttlMs: 30_000,
      now: () => current,
      logger: silent,
    });
    await gate.assertReady(current + 5_000, () => false);
    expect(calls).toHaveLength(2);
    await gate.assertReady(current + 5_000, () => false);
    expect(calls).toHaveLength(2);
    current += 30_000;
    await gate.assertReady(current + 5_000, () => false);
    expect(calls).toHaveLength(4);
    // A clock that stepped back must not keep the cached answer alive.
    current -= 60_000;
    await gate.assertReady(current + 5_000, () => false);
    expect(calls).toHaveLength(6);
  });

  it('propagates query timeouts and maps other failures to GateReadError', async () => {
    const timeoutGate = createMetricsGate({
      db: {
        async query() {
          throw new QueryTimeoutError();
        },
      },
      chainIds: CHAINS,
      staleMs: 3_600_000,
      ttlMs: 30_000,
      now: () => NOW,
      logger: silent,
    });
    await expect(timeoutGate.assertReady(NOW + 5_000, () => false)).rejects.toBeInstanceOf(
      QueryTimeoutError,
    );
    const failedGate = createMetricsGate({
      db: {
        async query() {
          throw new Error('connection refused');
        },
      },
      chainIds: CHAINS,
      staleMs: 3_600_000,
      ttlMs: 30_000,
      now: () => NOW,
      logger: silent,
    });
    await expect(failedGate.assertReady(NOW + 5_000, () => false)).rejects.toBeInstanceOf(
      GateReadError,
    );
  });
});
