import type { Pool, PoolClient } from 'pg';
import { describe, expect, it, vi } from 'vitest';

import {
  createPoolQueryExecutor,
  QueryAbortedError,
  QueryTimeoutError,
} from '../../src/metrics/api/query-executor.ts';

type FakeClient = {
  client: PoolClient;
  calls: string[];
  release: ReturnType<typeof vi.fn>;
};

function fakeClient(): FakeClient {
  const calls: string[] = [];
  const release = vi.fn();
  const client = {
    query: vi.fn(async (text: string) => {
      calls.push(text);
      return { rows: [] };
    }),
    release,
  } as unknown as PoolClient;
  return { client, calls, release };
}

function poolReturning(connect: () => Promise<PoolClient>): Pool {
  return { connect } as unknown as Pool;
}

describe('metrics api query executor', () => {
  it('recomputes the statement timeout after waiting for a pooled connection', async () => {
    let nowMs = 1_000;
    const { client, calls, release } = fakeClient();
    const pool = poolReturning(async () => {
      nowMs = 4_500;
      return client;
    });
    const executor = createPoolQueryExecutor(pool, { now: () => nowMs });

    await executor.query('SELECT 1', [], 5_000, () => false);

    expect(calls).toEqual([
      'BEGIN READ ONLY',
      'SET LOCAL statement_timeout = 500',
      'SELECT 1',
      'COMMIT',
    ]);
    expect(release).toHaveBeenCalledTimes(1);
  });

  it('releases the connection and times out when connect consumes the budget', async () => {
    let nowMs = 1_000;
    const { client, calls, release } = fakeClient();
    const pool = poolReturning(async () => {
      nowMs = 4_950;
      return client;
    });
    const executor = createPoolQueryExecutor(pool, { now: () => nowMs });

    await expect(executor.query('SELECT 1', [], 5_000, () => false)).rejects.toBeInstanceOf(
      QueryTimeoutError,
    );
    expect(calls).toEqual([]);
    expect(release).toHaveBeenCalledTimes(1);
  });

  it('releases the connection and aborts when the client disconnects during connect', async () => {
    let aborted = false;
    const { client, calls, release } = fakeClient();
    const pool = poolReturning(async () => {
      aborted = true;
      return client;
    });
    const executor = createPoolQueryExecutor(pool);

    await expect(
      executor.query('SELECT 1', [], Date.now() + 8_000, () => aborted),
    ).rejects.toBeInstanceOf(QueryAbortedError);
    expect(calls).toEqual([]);
    expect(release).toHaveBeenCalledTimes(1);
  });
});
