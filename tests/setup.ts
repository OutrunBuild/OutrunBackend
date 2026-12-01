import { Pool } from 'pg';

// Local default for DATABASE_URL_TEST: PostgreSQL 16 peer auth over the unix
// socket, no credentials involved. Other environments set DATABASE_URL_TEST to
// their own test database; emptying it makes the DB-backed suites skip (the
// pooled suites are gated with describe.skipIf / it.skipIf). It must point at a
// dedicated, disposable database:
// migrations.test resets it with DROP SCHEMA public CASCADE (wiping every
// object in public), and the connecting role must own that schema.
process.env.DATABASE_URL_TEST ??= 'postgres:///outrun_test?host=/var/run/postgresql';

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
    // A ledger stopped at 001 legally lacks the column too (down-002 removed
    // it) and plain `up` heals that state — only warn when the ledger itself
    // says 002 was applied. No ledger table at all: nothing applied 002, stay
    // quiet (the suites surface any reverse drift on their own).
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
