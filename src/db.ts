// Database pool construction: every pool pins a 5 s server-side
// statement timeout and a 1 s connection deadline, so a stuck scan cannot hold
// a worker lane (or a health probe) open indefinitely. The known long scans —
// seed's single set-based insert, reconcile's four (row count, supply page,
// omni-incomplete scan, landed-set divergence probe) and treasury's two (row
// count, revaluation pass) — opt into a higher timeout per query via queryLong;
// every other query keeps the 5 s default.
import { DatabaseError, Pool, type PoolConfig, type QueryResult, type QueryResultRow } from 'pg';

/** statement_timeout = 5s. */
export const DB_STATEMENT_TIMEOUT_MS = 5_000;
/** connectionTimeoutMillis = 1000. */
export const DB_CONNECTION_TIMEOUT_MS = 1_000;
/** The elevated timeout the known long scans may use. */
export const DB_LONG_STATEMENT_TIMEOUT_MS = 120_000;

/**
 * Answers the `error` event of a checked-out client. A session lost mid-query
 * rejects the query anyway; the event only has to be listened to, because
 * pg-pool strips its own listener while a client is checked out and Node
 * treats an unlistened `error` as an uncaught exception.
 */
const answerConnectionError = (): void => {};

/**
 * Build a pool with the default timeouts; `max` follows the caller's role budget.
 *
 * A pool must carry an `error` listener: pg-pool re-emits a dead idle
 * connection's error on the pool. The dead client is already evicted by the
 * time the pool emits, so the next `connect()` builds a fresh one and
 * `onIdleError` only reports; it defaults to silence because the next query
 * surfaces the loss.
 */
export function createDatabasePool(
  connectionString: string,
  max?: number,
  onIdleError: (error: Error) => void = () => {},
  timeouts: {
    statementTimeoutMs?: number;
    connectionTimeoutMs?: number;
    queryTimeoutMs?: number;
    applicationName?: string;
    options?: string;
  } = {},
): Pool {
  const config: PoolConfig = {
    connectionString,
    statement_timeout: timeouts.statementTimeoutMs ?? DB_STATEMENT_TIMEOUT_MS,
    connectionTimeoutMillis: timeouts.connectionTimeoutMs ?? DB_CONNECTION_TIMEOUT_MS,
  };
  if (timeouts.queryTimeoutMs !== undefined) config.query_timeout = timeouts.queryTimeoutMs;
  if (timeouts.applicationName !== undefined) config.application_name = timeouts.applicationName;
  if (timeouts.options !== undefined) config.options = timeouts.options;
  if (max !== undefined) config.max = max;
  const pool = new Pool(config);
  pool.on('error', onIdleError);
  // Every checkout gets its error answered, whoever called pool.connect();
  // release hands the client back to the pool's own listener.
  pool.on('acquire', (client) => client.on('error', answerConnectionError));
  pool.on('release', (_error, client) => client.removeListener('error', answerConnectionError));
  return pool;
}

/**
 * The same DB clock at the precision the column stores. `Date` carries only
 * milliseconds, while `timestamptz` and `invalidated_at` carry microseconds; a
 * settle stamp truncated to ms can look older than a row stamped later in the
 * same millisecond and leave it uncleared. Version predicates that compare
 * database rows must use this string, not a JS Date.
 */
export async function readDatabaseNowPrecise(pool: Pool): Promise<string> {
  const { rows } = await pool.query<{ now: string }>(
    `SELECT to_char(now() AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS now`,
  );
  const value = rows[0]?.now;
  if (value === undefined) throw new Error('database did not report now()');
  return value;
}

/**
 * Run one known long scan under the elevated statement timeout, with JIT off.
 * `SET LOCAL` is transaction-scoped, so the connection returns to the pool with
 * the defaults intact.
 *
 * JIT is off because these statements are wide (jsonb set-returning expansion,
 * correlated subqueries, `LIMIT` on a parameter the planner cannot scale), so
 * their estimate crosses the cost thresholds on every execution while the lanes
 * cap the rows they touch — compilation then costs more than the execution it
 * accelerates (measured on the treasury window: ~2.2 s of JIT over ~0.5 s of
 * work). JIT only picks an execution strategy; it never changes a result.
 */
export async function queryLong<Row extends QueryResultRow>(
  pool: Pool,
  sql: string,
  params: readonly unknown[],
): Promise<QueryResult<Row>> {
  const client = await pool.connect();
  try {
    await client.query(
      `BEGIN; SET LOCAL statement_timeout = ${String(DB_LONG_STATEMENT_TIMEOUT_MS)}; SET LOCAL jit = off`,
    );
    const result = await client.query<Row>(sql, params as unknown[]);
    await client.query('COMMIT');
    return result;
  } catch (error) {
    await client.query('ROLLBACK').catch(() => {
      // The original failure is the one worth surfacing.
    });
    throw error;
  } finally {
    client.release();
  }
}

/**
 * Retry a deadlock (40P01) exactly once. The operation is re-run
 * only for a deadlock; every other failure propagates unchanged.
 */
async function withDeadlockRetry<T>(run: () => Promise<T>): Promise<T> {
  try {
    return await run();
  } catch (error) {
    if (error instanceof DatabaseError && error.code === '40P01') {
      return await run();
    }
    throw error;
  }
}

/** `pool.query` with the deadlock retry. */
export function queryWithRetry<Row extends QueryResultRow>(
  pool: Pool,
  sql: string,
  params: readonly unknown[],
): Promise<QueryResult<Row>> {
  return withDeadlockRetry(() => pool.query<Row>(sql, params as unknown[]));
}

/** `queryLong` with the deadlock retry. */
export function queryLongWithRetry<Row extends QueryResultRow>(
  pool: Pool,
  sql: string,
  params: readonly unknown[],
): Promise<QueryResult<Row>> {
  return withDeadlockRetry(() => queryLong<Row>(pool, sql, params));
}

const CONNECTION_ERROR_CODES = new Set([
  'ECONNREFUSED',
  'ECONNRESET',
  'EPIPE',
  'ETIMEDOUT',
  'ENOTFOUND',
  'EHOSTUNREACH',
  'ENETUNREACH',
  'ESHUTDOWN',
]);
const CONNECTION_ERROR_PATTERNS = [
  /timeout exceeded when trying to connect/i,
  /connection terminated/i,
  /has encountered a connection error/i,
  /cannot use a pool after calling end/i,
];

/**
 * A failure no per-row retry can fix: the pool cannot reach the server. A
 * batch writer that falls back to one-row statements here turns one outage
 * into one pool-acquisition timeout per row, so the lane must abort the round
 * and let the next tick retry the whole unit instead.
 */
export function isConnectionFailure(error: unknown): boolean {
  if (!(error instanceof Error)) return false;
  const code = (error as { code?: unknown }).code;
  if (typeof code === 'string') {
    if (code.startsWith('08')) return true; // SQLSTATE class 08: connection exception
    if (code === '57P01' || code === '57P02' || code === '57P03') return true; // shutdown states
    if (CONNECTION_ERROR_CODES.has(code)) return true;
  }
  return CONNECTION_ERROR_PATTERNS.some((pattern) => pattern.test(error.message));
}

/**
 * Whether a failed batch write is worth retrying one row at a time. Only a
 * row-scoped data/integrity error (SQLSTATE class 22/23) is: the rest — a lost
 * connection, a server shutdown, a statement timeout under load, schema drift,
 * an unknown error — applies to the whole round, and per-row retries would
 * multiply it into one slow failure per row instead of failing once.
 */
export function canRetryPerRow(error: unknown): boolean {
  if (!(error instanceof Error)) return false;
  const code = (error as { code?: unknown }).code;
  return typeof code === 'string' && (code.startsWith('22') || code.startsWith('23'));
}
