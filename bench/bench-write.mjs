// Per-verse write benchmark: the shape of the price lane before batching.
// Each verse is one UPDATE over three chain rows plus one verse_totals upsert,
// each statement in its own transaction. A read probe runs concurrently.
//
// Usage: node bench/bench-write.mjs <verses> <rate> <workers> <readers>
import {
  Pool,
  DATABASE_URL,
  openReadPool,
  quantiles,
  requireDestructive,
  startReadProbe,
} from './common.mjs';
import { createPacer } from '../src/pacing.ts';

requireDestructive('bench-write updates verse_metrics and upserts verse_totals');

const verses = Number(process.argv[2] ?? 2000);
const rate = Number(process.argv[3] ?? 500);
const workers = Number(process.argv[4] ?? 1);
const readers = Number(process.argv[5] ?? 1);
const chains = [421614, 84532, 11155111];

const pool = new Pool({
  connectionString: DATABASE_URL,
  max: 10,
  statement_timeout: 5000,
  connectionTimeoutMillis: 1000,
});
const readPool = openReadPool();
const pacer = rate > 0 ? createPacer(rate) : { pace: async () => {} };
const writeLatencies = [];
const readLatencies = [];
const readErrors = { count: 0 };
let done = false;
let written = 0;
let errors = 0;

const UPDATE_SQL = `UPDATE verse_metrics m
  SET local_market_value_uasset = v.lv,
      chain_market_cap_uasset = v.cc,
      updated_at = now()
  FROM (VALUES
    ($3::int, $1::numeric, $1::numeric),
    ($4::int, $1::numeric, $1::numeric),
    ($5::int, $1::numeric, $1::numeric)
  ) AS v(chain_id, lv, cc)
  WHERE m.verse_id = $2::numeric AND m.chain_id = v.chain_id`;

const UPSERT_SQL = `INSERT INTO verse_totals (verse_id, raise_asset, market_cap_uasset, updated_at)
  VALUES ($1::numeric, 'UUSD', $1::numeric, now())
  ON CONFLICT (verse_id) DO UPDATE
  SET market_cap_uasset = EXCLUDED.market_cap_uasset, updated_at = now()`;

async function writer(workerId) {
  for (let i = workerId + 1; i <= verses; i += workers) {
    await pacer.pace(4);
    const t0 = performance.now();
    try {
      await pool.query(UPDATE_SQL, [i, i, chains[0], chains[1], chains[2]]);
      await pool.query(UPSERT_SQL, [i]);
      written += 1;
    } catch {
      errors += 1;
    }
    writeLatencies.push(performance.now() - t0);
  }
}

const probe = readers > 0 ? startReadProbe(readPool, readLatencies, readErrors, () => done) : null;
const startedAt = performance.now();
if (verses === 0) {
  await new Promise((resolve) => setTimeout(resolve, 5000));
} else {
  await Promise.all(Array.from({ length: workers }, (_, i) => writer(i)));
}
done = true;
if (probe !== null) await probe;
const elapsed = (performance.now() - startedAt) / 1000;

console.log(
  JSON.stringify({
    verses,
    rate,
    workers,
    readers,
    elapsedSec: Number(elapsed.toFixed(2)),
    versesPerSec: Number((written / elapsed).toFixed(1)),
    rowVersionsPerSec: Number(((written * 4) / elapsed).toFixed(1)),
    errors,
    write: quantiles(writeLatencies),
    read: quantiles(readLatencies),
    readErrors: readErrors.count,
  }),
);
await pool.end();
await readPool.end();
