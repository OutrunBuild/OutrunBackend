// Bucket-path benchmark: the rollup's local 24h volume sum and the daily
// reconcile's 25h bucket repair, on a seeded `verse_volume_hour` window.
// The price lane's ingestion (the Graph read that writes those buckets) is
// covered by bench-price-lane/bench-mixed; this isolates the DB cost the new
// shared-ingestion design puts on the fixed VPS.
//
// Usage (destructive to the bench DB's bucket/dirty tables):
//   BENCH_ALLOW_DESTRUCTIVE=1 DATABASE_URL=... node bench/bench-buckets.mjs
// Env: H=50000 (verses), RATE=2000 (write rows/s), CHANGE_EVERY=10000
//      (repair one bucket every N; 0 = none), READ_RATE=1000000 (reconcile read pacer)
import { loadConfig } from '../src/config.ts';
import { createDatabasePool, queryLong } from '../src/db.ts';
import { createDirtyStore } from '../src/ingest/dirty.ts';
import { runReconcile } from '../src/lanes/reconcile.ts';
import { runRollupLane } from '../src/lanes/rollup.ts';
import { DATABASE_URL } from './common.mjs';

const H = Number(process.env.H ?? 50000);
const RATE = Number(process.env.RATE ?? 2000);
const CHANGE_EVERY = Number(process.env.CHANGE_EVERY ?? 10000);
const READ_RATE = Number(process.env.READ_RATE ?? 1_000_000);
const RECONCILE_SAMPLE = Number(process.env.RECONCILE_SAMPLE ?? 100);
const CHAIN = 421614;
if (process.env.BENCH_ALLOW_DESTRUCTIVE !== '1') {
  console.error(
    'refusing to truncate the bench bucket/dirty tables: set BENCH_ALLOW_DESTRUCTIVE=1',
  );
  process.exit(1);
}

const config = loadConfig({
  DATABASE_URL,
  RECOMPUTE_TOKEN: 'bench',
  SUBGRAPH_URL_421614: 'http://127.0.0.1:1/graphql',
  SUBGRAPH_URL_84532: 'http://127.0.0.1:1/graphql',
  SUBGRAPH_URL_11155111: 'http://127.0.0.1:1/graphql',
  WRITE_RATE: String(RATE),
});
const pool = createDatabasePool(DATABASE_URL, 8);
const quiet = { warn() {}, error() {}, info() {}, debug() {} };

const nowSec = BigInt(Math.floor(Date.now() / 1000));
const hourStart = (nowSec / 3600n) * 3600n;
const E18 = 10n ** 18n;

await pool.query('TRUNCATE verse_volume_hour, dirty, rollup_apr_state, hour_bucket_state');
// The seed leaves synthetic nonzero volumes; clear them so the rollup's
// candidate set is the local window (the steady state), not a one-time decay.
await queryLong(pool, 'UPDATE verse_totals SET volume_uasset_24h = 0 WHERE volume_uasset_24h <> 0');
const seedStart = performance.now();
// 25 buckets per verse: hourStart - 24h .. hourStart. The rollup's 24h sum
// includes the oldest bucket (windowStart is inclusive).
await queryLong(
  pool,
  `INSERT INTO verse_volume_hour (verse_id, chain_id, hour_start, volume_uasset)
   SELECT v::numeric, $1,
          TIMESTAMPTZ 'epoch' + ($2::bigint - h * 3600) * INTERVAL '1 second',
          (v * 1000 + h)::numeric * 1000000000000000000
   FROM generate_series(1, $3) AS v
   CROSS JOIN generate_series(0, 24) AS h`,
  [CHAIN, hourStart.toString(), H],
);
const seedSec = (performance.now() - seedStart) / 1000;

const emptyVaultPage = { rows: [], headTimestamp: null, hasIndexingErrors: false };
const rollupReader = {
  async fetchHourBuckets() {
    return [];
  },
  async fetchVaultsChangedPage() {
    return emptyVaultPage;
  },
  async fetchVaultsPage() {
    return emptyVaultPage;
  },
  async fetchVerseIdsByVault() {
    return new Map();
  },
};

const rollupStart = performance.now();
const rollup = await runRollupLane({
  pool,
  config,
  reader: rollupReader,
  logger: quiet,
  writeRate: RATE,
});
const rollupSec = (performance.now() - rollupStart) / 1000;

// The real 25h window the daily reconcile would re-read; every CHANGE_EVERY-th
// bucket carries a one-unit drift so the repair path (guarded upsert + price
// dirty enqueue) is exercised, not just the read.
const buckets = [];
let changed = 0;
for (let verse = 1; verse <= H; verse += 1) {
  for (let hour = 0; hour < 25; hour += 1) {
    const index = verse * 25 + hour;
    const drift = CHANGE_EVERY > 0 && index % CHANGE_EVERY === 0 ? 1n : 0n;
    if (drift === 1n) changed += 1;
    buckets.push({
      verseId: BigInt(verse),
      chainId: CHAIN,
      hourStart: hourStart - BigInt(hour) * 3600n,
      volumeUAsset: (BigInt(verse) * 1000n + BigInt(hour) + drift) * E18,
    });
  }
}
const hourBuckets = {
  async fetchHourBuckets() {
    return buckets;
  },
};
const emptyReader = {
  async *fetchChangedVerses() {},
  async fetchVersesByIds() {
    return { verses: [], headBlock: 0n };
  },
};
const ports = {
  async readThresholds() {
    return new Map();
  },
  async readTotalSupplies() {
    return new Map();
  },
  async readUAssetDecimals() {
    return new Map();
  },
};
const governors = {
  async resolveGovernor() {
    return null;
  },
  async resolveGovernors() {
    return { resolved: new Map(), failed: 0 };
  },
};
const dirty = createDirtyStore(pool);

const reconcileStart = performance.now();
const reconcile = await runReconcile({
  pool,
  config,
  reader: emptyReader,
  hourBuckets,
  ports,
  dirty,
  governors,
  logger: quiet,
  sampleSize: RECONCILE_SAMPLE,
  omniLimit: 0,
  runIntervalMs: 0,
  readRate: READ_RATE,
});
const reconcileSec = (performance.now() - reconcileStart) / 1000;
const { rows: dirtyRows } = await pool.query(
  "SELECT count(*)::int AS n FROM dirty WHERE lane = 'price'",
);

console.log(
  JSON.stringify(
    {
      verses: H,
      rate: RATE,
      buckets: H * 25,
      seedSec: Number(seedSec.toFixed(2)),
      rollup: {
        sec: Number(rollupSec.toFixed(2)),
        scanned: rollup.scanned,
        written: rollup.written,
        upsertedBuckets: rollup.upsertedBuckets,
        deletedBuckets: rollup.deletedBuckets,
      },
      reconcile: {
        sec: Number(reconcileSec.toFixed(2)),
        sampleSize: RECONCILE_SAMPLE,
        readRate: READ_RATE,
        changedBuckets: changed,
        priceDirtyRows: dirtyRows[0]?.n ?? 0,
        partial: reconcile.partial,
        errors: reconcile.errors,
      },
    },
    null,
    2,
  ),
);
await pool.end();
