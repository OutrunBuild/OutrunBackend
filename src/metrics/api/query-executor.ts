// Deadline-bounded read-only query execution. Every statement runs in a
// transaction that sets its own local statement_timeout to the remaining
// request budget (capped at 5 s), so a fallback query can never push the total
// response past the client deadline.
import type { Pool, PoolClient } from 'pg';

import { isConnectionFailure } from '../../db.ts';

export const MAX_STATEMENT_TIMEOUT_MS = 5_000;
const MIN_QUERY_BUDGET_MS = 100;

export class QueryTimeoutError extends Error {
  constructor(message = 'query deadline exceeded') {
    super(message);
    this.name = 'QueryTimeoutError';
  }
}

export class QueryDataError extends Error {
  constructor(message = 'invalid query input') {
    super(message);
    this.name = 'QueryDataError';
  }
}

export class QueryUnavailableError extends Error {
  constructor(message = 'database unavailable') {
    super(message);
    this.name = 'QueryUnavailableError';
  }
}

export class QueryAbortedError extends Error {
  constructor() {
    super('request aborted');
    this.name = 'QueryAbortedError';
  }
}

export type QueryResultRows = { rows: readonly Record<string, unknown>[] };

export type QueryExecutor = {
  query(
    text: string,
    values: readonly unknown[],
    deadlineAt: number,
    isAborted: () => boolean,
  ): Promise<QueryResultRows>;
};

type SqlStateError = { code?: unknown };

function sqlStateOf(error: unknown): string | null {
  if (typeof error !== 'object' || error === null) return null;
  const code = (error as SqlStateError).code;
  return typeof code === 'string' ? code : null;
}

export function createPoolQueryExecutor(
  pool: Pool,
  options: { now?: () => number } = {},
): QueryExecutor {
  const now = options.now ?? Date.now;

  return {
    async query(text, values, deadlineAt, isAborted) {
      if (isAborted()) throw new QueryAbortedError();
      const startedAt = now();
      const remaining = deadlineAt - startedAt;
      if (remaining < MIN_QUERY_BUDGET_MS) throw new QueryTimeoutError();
      let client: PoolClient;
      try {
        client = await pool.connect();
      } catch (error) {
        if (isAborted() || now() >= deadlineAt) throw new QueryTimeoutError();
        throw new QueryUnavailableError(
          isConnectionFailure(error) ? 'database connection failed' : 'database acquire failed',
        );
      }
      let released = false;
      const release = (): void => {
        if (released) return;
        released = true;
        client.release();
      };
      if (isAborted()) {
        release();
        throw new QueryAbortedError();
      }
      const remainingAfterConnect = deadlineAt - now();
      if (remainingAfterConnect < MIN_QUERY_BUDGET_MS) {
        release();
        throw new QueryTimeoutError();
      }
      const timeoutMs = Math.max(
        1,
        Math.min(MAX_STATEMENT_TIMEOUT_MS, Math.floor(remainingAfterConnect)),
      );
      try {
        await client.query('BEGIN READ ONLY');
        await client.query(`SET LOCAL statement_timeout = ${String(timeoutMs)}`);
        const result = await client.query(text, values as unknown[]);
        await client.query('COMMIT');
        return { rows: result.rows as readonly Record<string, unknown>[] };
      } catch (error) {
        await client.query('ROLLBACK').catch(() => {});
        const code = sqlStateOf(error);
        const message = error instanceof Error ? error.message : '';
        if (code === '57014' || now() >= deadlineAt || /timeout/i.test(message)) {
          throw new QueryTimeoutError();
        }
        if (code !== null && code.startsWith('22')) throw new QueryDataError();
        if (isAborted()) throw new QueryAbortedError();
        throw new QueryUnavailableError();
      } finally {
        release();
      }
    },
  };
}

export function createDeadline(
  timeoutMs: number,
  now: () => number = Date.now,
  isAborted: () => boolean = () => false,
): { deadlineAt: number; remainingMs: () => number; isAborted: () => boolean } {
  const deadlineAt = now() + timeoutMs;
  return {
    deadlineAt,
    remainingMs: () => Math.max(0, deadlineAt - now()),
    isAborted,
  };
}

export function createReadOnlyPoolOptions(
  connectionTimeoutMs: number,
  queryTimeoutMs: number,
): {
  statementTimeoutMs: number;
  connectionTimeoutMs: number;
  queryTimeoutMs: number;
  applicationName: string;
  options: string;
} {
  return {
    statementTimeoutMs: MAX_STATEMENT_TIMEOUT_MS,
    connectionTimeoutMs,
    queryTimeoutMs,
    applicationName: 'outrun-metrics-api',
    options: '-c default_transaction_read_only=on',
  };
}
