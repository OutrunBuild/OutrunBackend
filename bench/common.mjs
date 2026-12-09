// Shared helpers for the target-machine benchmarks.
//
// The scripts are destructive only to the bench database named by DATABASE_URL;
// they never touch a production database on their own. The read probe uses the
// partial index that serves the frontend's market-cap ranking:
//   verse_totals_market_cap (raise_asset, market_cap_uasset DESC, verse_id DESC)
//   WHERE market_cap_uasset IS NOT NULL
import pg from 'pg';

export const { Client, Pool } = pg;

export const DATABASE_URL =
  process.env.DATABASE_URL ?? 'postgres:///outrun_bench?host=/var/run/postgresql';

export const RANK_SQL = `SELECT verse_id::text, market_cap_uasset::text
  FROM verse_totals
  WHERE raise_asset = 'UUSD' AND market_cap_uasset IS NOT NULL
  ORDER BY market_cap_uasset DESC, verse_id DESC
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
