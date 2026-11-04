// Database pool construction (spec §3.5): every pool pins a 5 s server-side
// statement timeout and a 1 s connection deadline, so a stuck scan cannot hold
// a worker lane (or a health probe) open indefinitely. The four known long
// scans (reconcile's row count, its supply page, its omni-incomplete scan,
// and its landed-set divergence probe) opt into a higher timeout per query via
// queryLong; no other query does.
import { Pool, type PoolConfig, type QueryResult, type QueryResultRow } from 'pg';

/** Spec §3.5: statement_timeout = 5s. */
export const DB_STATEMENT_TIMEOUT_MS = 5_000;
/** Spec §3.5: connectionTimeoutMillis = 1000. */
export const DB_CONNECTION_TIMEOUT_MS = 1_000;
/** The elevated timeout the documented long scans may use. */
export const DB_LONG_STATEMENT_TIMEOUT_MS = 120_000;

/** Build a pool with the spec timeouts; `max` follows the caller's role budget. */
export function createDatabasePool(connectionString: string, max?: number): Pool {
  const config: PoolConfig = {
    connectionString,
    statement_timeout: DB_STATEMENT_TIMEOUT_MS,
    connectionTimeoutMillis: DB_CONNECTION_TIMEOUT_MS,
  };
  if (max !== undefined) config.max = max;
  return new Pool(config);
}

/**
 * Run one known long scan under the elevated statement timeout. `SET LOCAL`
 * is transaction-scoped, so the connection returns to the pool with the
 * default timeout intact.
 */
export async function queryLong<Row extends QueryResultRow>(
  pool: Pool,
  sql: string,
  params: readonly unknown[],
): Promise<QueryResult<Row>> {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    await client.query(`SET LOCAL statement_timeout = ${String(DB_LONG_STATEMENT_TIMEOUT_MS)}`);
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
