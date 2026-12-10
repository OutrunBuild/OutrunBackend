// One rollup APR sweep round over H vaults. The graph reader is faked: every
// vault maps 1:1 to a seeded verse, all page reads return fresh heads, and the
// changed feed is empty so the round exercises the weekly sweep path. The
// volume phase is emptied (no buckets, zero volumes) so the measurement is the
// APR write shape: one statement per vault before the batch writer, one
// statement per 100 rows after.
//
// Usage: RATE=1000000 H=50000 node bench/bench-apr.mjs
//   RATE=2000 (production) makes the round pacer-bound: H rows = H/2000 s.
//   RATE=1000000 disables pacing and isolates the statement cost.
import { Pool, DATABASE_URL } from './common.mjs';
import { loadConfig } from '../src/config.ts';
import { createDatabasePool, queryLong } from '../src/db.ts';
import { runRollupLane } from '../src/lanes/rollup.ts';

const H = Number(process.env.H ?? 50000);
const RATE = Number(process.env.RATE ?? 2000);
const CHAIN = 421614;
const now = BigInt(Math.floor(Date.now() / 1000));

if (process.env.BENCH_ALLOW_DESTRUCTIVE !== '1') {
  console.error('bench-apr clears bench tables: set BENCH_ALLOW_DESTRUCTIVE=1');
  process.exit(1);
}

const pool = createDatabasePool(DATABASE_URL, 8);
const config = loadConfig({
  DATABASE_URL,
  RECOMPUTE_TOKEN: 'bench',
  SUBGRAPH_URL_421614: 'http://127.0.0.1:1/graphql',
  SUBGRAPH_URL_84532: 'http://127.0.0.1:1/graphql',
  SUBGRAPH_URL_11155111: 'http://127.0.0.1:1/graphql',
});

// Destructive to the bench database only: it truncates the bucket/APR state
// and zeroes stored volumes on DATABASE_URL, so the runner must set
// BENCH_ALLOW_DESTRUCTIVE=1. It never connects anywhere else.
await queryLong(pool, 'TRUNCATE verse_volume_hour, hour_bucket_state, rollup_apr_state');
await queryLong(pool, 'UPDATE verse_totals SET volume_uasset_24h = 0 WHERE volume_uasset_24h <> 0');
// Every seeded row starts without an APR anchor, so the sweep writes H rows on
// the first (and, with unchanged vault rates, none on the second) round.
await queryLong(
  pool,
  `UPDATE verse_totals
   SET staking_apr = NULL, last_rate_at = NULL, apr_chain_id = NULL
   WHERE verse_id <= $1::numeric`,
  [String(H)],
);

const idOf = (index) => `0x${index.toString(16).padStart(40, '0')}`;
const vaults = Array.from({ length: H }, (_, index) => ({
  id: idOf(index + 1),
  vault: idOf(index + 1),
  deployedAt: now - 30n * 86_400n,
  lastRate: 1_050n * 10n ** 15n,
  lastRateAt: now,
  startRate7d: 1_050n * 10n ** 15n,
}));
const verseOfVault = new Map(vaults.map((vault, index) => [vault.vault, BigInt(index + 1)]));
const PAGE = 1000;
const pageAfter = (cursor) => {
  // Fixed-width hex ids: the value is the 1-based vault number, so the next
  // page starts at that 0-based index.
  const start = cursor === '' ? 0 : Number(BigInt(cursor));
  return vaults.slice(start, start + PAGE);
};
const reader = {
  async fetchHourBuckets() {
    return [];
  },
  async fetchVaultsChangedPage() {
    return { rows: [], headTimestamp: now, hasIndexingErrors: false };
  },
  async fetchVaultsPage(_chainId, cursor) {
    return {
      rows: _chainId === CHAIN ? pageAfter(cursor) : [],
      headTimestamp: now,
      hasIndexingErrors: false,
    };
  },
  async fetchVerseIdsByVault(_chainId, batch) {
    return new Map(
      batch
        .map((vault) => [vault.toLowerCase(), verseOfVault.get(vault.toLowerCase())])
        .filter((entry) => entry[1] !== undefined),
    );
  },
};
const quiet = { warn() {}, error() {}, info() {}, debug() {} };

const startedAt = performance.now();
const result = await runRollupLane({
  pool,
  config,
  reader,
  logger: quiet,
  writeRate: RATE,
});
const sec = (performance.now() - startedAt) / 1000;
console.log(
  JSON.stringify({
    H,
    rate: RATE,
    sec: Number(sec.toFixed(2)),
    scanned: result.scanned,
    written: result.written,
    upsertedBuckets: result.upsertedBuckets,
  }),
);
await pool.end();
