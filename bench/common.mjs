// Shared helpers for the target-machine benchmarks.
//
// The scripts target the bench database named by DATABASE_URL. Any script that
// writes, truncates, or runs DDL on it must call requireDestructive first so a
// mispointed connection string cannot mutate a shared database; the read probe
// uses the partial index that serves the frontend's market-cap ranking:
//   verse_totals_market_cap (raise_asset, market_cap_uasset DESC, verse_id DESC)
//   WHERE market_cap_uasset IS NOT NULL
import pg from 'pg';

export const { Client, Pool } = pg;

/** Refuse to run a mutating bench script without an explicit destructive opt-in. */
export function requireDestructive(action) {
  if (process.env.BENCH_ALLOW_DESTRUCTIVE !== '1') {
    console.error(`${action}: set BENCH_ALLOW_DESTRUCTIVE=1`);
    process.exit(1);
  }
}

export const DATABASE_URL =
  process.env.DATABASE_URL ?? 'postgres:///outrun_bench?host=/var/run/postgresql';

// Qualify the ORDER BY columns: unqualified names resolve to the cast output
// columns (`market_cap_uasset::text`), which forces a full scan and a text
// sort instead of the numeric index order. The frontend query qualifies too.
export const RANK_SQL = `SELECT t.verse_id::text, t.market_cap_uasset::text
  FROM verse_totals t
  WHERE t.raise_asset = 'UUSD' AND t.market_cap_uasset IS NOT NULL
  ORDER BY t.market_cap_uasset DESC, t.verse_id DESC
  LIMIT 24`;

export function quantiles(values) {
  if (values.length === 0) return { p50: 0, p95: 0, p99: 0 };
  const sorted = [...values].sort((a, b) => a - b);
  const at = (q) => sorted[Math.min(sorted.length - 1, Math.floor(sorted.length * q))] ?? 0;
  return {
    p50: Number(at(0.5).toFixed(2)),
    p95: Number(at(0.95).toFixed(2)),
    p99: Number(at(0.99).toFixed(2)),
  };
}

export function openReadPool() {
  return new Pool({
    connectionString: DATABASE_URL,
    max: 2,
    statement_timeout: 5000,
    connectionTimeoutMillis: 1000,
    options: '-c default_transaction_read_only=on',
  });
}

/** Run the frontend's ranking query every ~10ms until isDone() returns true. */
export async function startReadProbe(pool, latencies, errors, isDone) {
  while (!isDone()) {
    const t0 = performance.now();
    try {
      await pool.query(RANK_SQL);
      latencies.push(performance.now() - t0);
    } catch {
      errors.count += 1;
    }
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
}
