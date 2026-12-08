import { Client, Pool } from 'pg';
import { afterAll, beforeAll } from 'vitest';

// Local default for DATABASE_URL_TEST: PostgreSQL 16 peer auth over the unix
// socket, no credentials involved. Other environments set DATABASE_URL_TEST to
// their own test database; emptying it makes the DB-backed suites skip (the
// pooled suites are gated with describe.skipIf / it.skipIf). It must point at a
// dedicated, disposable database:
// migrations.test resets it with DROP SCHEMA public CASCADE (wiping every
// object in public), and the connecting role must own that schema.
process.env.DATABASE_URL_TEST ??= 'postgres:///outrun_test?host=/var/run/postgresql';

// Cross-process test-run mutex. fileParallelism: false serializes files inside
// one process; this session-level advisory lock extends that to a second vitest
// process (another checkout, a parallel agent) on the same test database. Each
// file holds it for its whole run, so schema drops and TRUNCATEs never
// interleave. A killed process releases it when its connection closes.
const TEST_RUN_LOCK_KEY = 742_119_022;
let testLock: Client | null = null;

beforeAll(async () => {
  if (!process.env.DATABASE_URL_TEST) return;
  const client = new Client({
    connectionString: process.env.DATABASE_URL_TEST,
    // The wait is deliberate: another run may hold the lock for minutes.
    statement_timeout: 0,
  });
  client.on('error', () => {});
  try {
    await client.connect();
    await client.query('SELECT pg_advisory_lock($1)', [TEST_RUN_LOCK_KEY]);
  } catch (error) {
    await client.end().catch(() => {});
    throw error;
  }
  testLock = client;
}, 600_000);

afterAll(async () => {
  const client = testLock;
  testLock = null;
  if (client === null) return;
  try {
    await client.query('SELECT pg_advisory_unlock($1)', [TEST_RUN_LOCK_KEY]);
  } finally {
    await client.end().catch(() => {});
  }
});

// Best-effort drift probe: suites self-heal with migrate('up'), but up trusts
// the pgmigrations ledger, so a ledger-ahead-of-schema database (sync_state
// present without backfill_cursor) stays broken until migrations.test's first
// test resets the schema mid-run — early suites go red with confusing
// "column does not exist" errors. Warn with the way out instead of failing.
async function probeDrift(): Promise<void> {
  if (!process.env.DATABASE_URL_TEST) return;
  const pool = new Pool({ connectionString: process.env.DATABASE_URL_TEST });
  try {
    const { rows } = await pool.query<{ drifted: boolean }>(
      `SELECT to_regclass('public.sync_state') IS NOT NULL
         AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_attribute
                         WHERE attrelid = to_regclass('public.sync_state')
                           AND attname = 'backfill_cursor'
                           AND NOT attisdropped) AS drifted`,
    );
    if (!rows[0]?.drifted) return;
    // A ledger missing the backfill_cursor migration also lacks the column and
    // plain `up` heals that state — only warn when the ledger records that
    // migration. No ledger table at all: nothing was applied, stay quiet (the
    // suites surface any reverse drift on their own).
    const ledger = await pool
      .query<{ ok: boolean }>(
        `SELECT EXISTS (SELECT 1 FROM pgmigrations WHERE name = '002_backfill_cursor') AS ok`,
      )
      .catch(() => ({ rows: [{ ok: false }] }));
    if (!ledger.rows[0]?.ok) return;
    console.warn(
      '[setup] test database drifted from its migration ledger (pgmigrations applied 002_backfill_cursor ' +
        'but sync_state lacks the column): suites running before migrations.test will go red until it ' +
        'heals the schema. Reset with "DROP SCHEMA IF EXISTS public CASCADE; CREATE SCHEMA public" and rerun.',
    );
  } finally {
    await pool.end();
  }
}

probeDrift().catch(() => {
  // Advisory only; the suites surface real connection errors themselves.
});
