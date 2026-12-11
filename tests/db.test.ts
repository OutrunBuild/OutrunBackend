// Long-lived Postgres objects under a server-side disconnect. node-postgres
// raises an `error` event when a session dies, and Node treats an unlistened
// `error` as an uncaught exception:
//   - a dead idle pool connection is reported and the pool carries on;
//   - a long scan whose session dies rejects instead of ending the process.
import { Client, type PoolClient } from 'pg';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';

import { canRetryPerRow, createDatabasePool, isConnectionFailure, queryLong } from '../src/db.ts';

const databaseUrl = process.env.DATABASE_URL_TEST ?? '';

const sleep = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

/**
 * Run `work` and return every uncaught exception it raised. An unlistened
 * `error` event surfaces as an uncaught exception; outside a test runner that
 * ends the process, and the runner itself only reports it after the run, so
 * the test has to listen for it to assert on it.
 */
async function uncaughtExceptionsDuring(work: () => Promise<void>): Promise<unknown[]> {
  const caught: unknown[] = [];
  const listener = (error: unknown): void => {
    caught.push(error);
  };
  process.on('uncaughtException', listener);
  try {
    await work();
  } finally {
    process.off('uncaughtException', listener);
  }
  return caught;
}

async function waitFor(predicate: () => Promise<boolean>, timeoutMs = 6_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await sleep(10);
  }
  throw new Error('condition not reached before the deadline');
}

describe('connection-failure classification', () => {
  function coded(code: string, message = 'failure'): Error {
    return Object.assign(new Error(message), { code });
  }

  it('classifies connection and shutdown failures as systemic', () => {
    for (const error of [
      coded('08006'), // connection_failure
      coded('08003', 'connection does not exist'),
      coded('57P01', 'terminating connection due to administrator command'),
      coded('57P03', 'the database system is starting up'),
      coded('ECONNREFUSED'),
      coded('ECONNRESET'),
      new Error('timeout exceeded when trying to connect'),
      new Error('Connection terminated unexpectedly'),
      new Error('Client has encountered a connection error and is not queryable'),
    ]) {
      expect(isConnectionFailure(error)).toBe(true);
    }
  });

  it('classifies only connection and shutdown failures', () => {
    expect(
      isConnectionFailure(coded('57014', 'canceling statement due to statement timeout')),
    ).toBe(false);
    expect(isConnectionFailure(coded('40P01', 'deadlock detected'))).toBe(false);
    expect(isConnectionFailure(coded('22P02', 'invalid input syntax for type numeric'))).toBe(
      false,
    );
    expect(isConnectionFailure(new Error('boom'))).toBe(false);
    expect(isConnectionFailure('not an error')).toBe(false);
  });

  it('retries a failed batch per row only for row-scoped errors', () => {
    expect(canRetryPerRow(coded('22P02', 'invalid input syntax for type numeric'))).toBe(true);
    expect(canRetryPerRow(coded('23502', 'null value in column violates not-null'))).toBe(true);
    expect(canRetryPerRow(coded('57014', 'canceling statement due to statement timeout'))).toBe(
      false,
    );
    expect(canRetryPerRow(coded('40P01', 'deadlock detected'))).toBe(false);
    expect(canRetryPerRow(coded('08006', 'connection failure'))).toBe(false);
    expect(canRetryPerRow(coded('ECONNRESET'))).toBe(false);
    expect(canRetryPerRow(new Error('boom'))).toBe(false);
    expect(canRetryPerRow('not an error')).toBe(false);
  });
});

describe.skipIf(databaseUrl === '')('database pool under a lost session', () => {
  let admin: Client;

  beforeAll(async () => {
    admin = new Client({ connectionString: databaseUrl });
    await admin.connect();
  });

  afterAll(async () => {
    await admin.end();
  });

  /** Sessions of this database, other than the admin connection, by state and last statement. */
  async function sessions(state: string, statement: string): Promise<number[]> {
    const { rows } = await admin.query<{ pid: number }>(
      `SELECT pid FROM pg_stat_activity
        WHERE datname = current_database() AND pid <> pg_backend_pid()
          AND state = $1 AND query LIKE $2`,
      [state, statement],
    );
    return rows.map((row) => row.pid);
  }

  it('keeps serving after the server terminates an idle pool connection', async () => {
    const pool = createDatabasePool(databaseUrl, 4);
    try {
      // Two clients held at once: released one at a time, the pool would hand
      // the same connection back and only one idle session would exist.
      const first = await pool.connect();
      let second: PoolClient | undefined;
      try {
        second = await pool.connect();
        await Promise.all([first.query('select 1'), second.query('select 1')]);
      } finally {
        second?.release();
        first.release();
      }
      const idle = await sessions('idle', 'select 1');
      expect(idle).toHaveLength(2);

      const uncaught = await uncaughtExceptionsDuring(async () => {
        await admin.query('SELECT pg_terminate_backend($1)', [idle[0]]);
        // The disconnect reaches the pool asynchronously; let it land.
        await sleep(300);
      });
      expect(uncaught).toEqual([]);

      const after = await pool.query<{ ok: number }>('select 1 as ok');
      expect(after.rows[0]?.ok).toBe(1);
    } finally {
      await pool.end().catch(() => {});
    }
  });

  it('keeps exactly one error listener per client across checkouts', async () => {
    const pool = createDatabasePool(databaseUrl, 1);
    try {
      let last: PoolClient | undefined;
      for (let index = 0; index < 12; index += 1) {
        const client = await pool.connect();
        // Checked out, the pool's own listener is gone: only its cover remains.
        const checkedOut = client.listenerCount('error');
        client.release();
        last = client;
        expect(checkedOut).toBe(1);
      }
      // Idle, the pool's listener is back and no cover was left behind.
      expect(last?.listenerCount('error')).toBe(1);
    } finally {
      await pool.end().catch(() => {});
    }
  });

  it('rejects a long scan whose session the server terminates', async () => {
    const pool = createDatabasePool(databaseUrl, 4);
    try {
      const scan = queryLong(pool, 'select pg_sleep(2) as ok', []);
      await waitFor(async () => (await sessions('active', '%pg_sleep%')).length === 1);
      const [pid] = await sessions('active', '%pg_sleep%');

      const uncaught = await uncaughtExceptionsDuring(async () => {
        await admin.query('SELECT pg_terminate_backend($1)', [pid]);
        await expect(scan).rejects.toThrow(/terminating connection|Connection terminated/);
        await sleep(300);
      });
      expect(uncaught).toEqual([]);

      const after = await pool.query<{ ok: number }>('select 1 as ok');
      expect(after.rows[0]?.ok).toBe(1);
    } finally {
      await pool.end().catch(() => {});
    }
  });
});
