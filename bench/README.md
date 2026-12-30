# Target-machine benchmarks

These scripts answer one question: **what does the Outrun write path do on the
box we intend to rent?** They are not a general-purpose load generator.

Target box: 4 vCPU / 8 GB RAM / 160 GB local NVMe, Ubuntu 24.04, Postgres 16 in
Docker, Node 26, pnpm 12.28.

## What is measured

| Script                  | Measures                                                                                                                                                           |
| ----------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `bench-commit.mjs`      | commit/fsync latency with `synchronous_commit` on/off                                                                                                              |
| `bench-write.mjs`       | per-verse write shape (3-chain UPDATE + upsert), read probe                                                                                                        |
| `bench-write-batch.mjs` | batched write shape (100 verses per statement), 1–8 workers                                                                                                        |
| `bench-price-lane.mjs`  | the real `runPriceLane` (hour-bucket ingest + price writes) with a fake Graph reader, read probe, actual pacer billing                                             |
| `bench-mixed.mjs`       | the real price and structure lanes plus loopback-recompute/reconcile-shaped writers, the rollup's local volume sum, read probe, pool starvation, consistency check |
| `bench-pool.mjs`        | pool acquisition under held long queries, comparing `max=4` and `max=8`                                                                                            |
| `bench-buckets.mjs`     | the rollup's local 24h volume sum and the reconcile's 25h bucket repair on a seeded `verse_volume_hour` window                                                     |
| `bench-apr.mjs`         | one rollup APR sweep round over H vaults (fake Graph, real Postgres): the batched write shape                                                                      |

The read probe is the frontend's ranking query, including the
`market_cap_uasset IS NOT NULL` predicate so it can use
`verse_totals_market_cap`.

The lane bench uses fake Graph data: every seeded verse is an active
candidate. The seed is skewed (70% genesis, 20% locked, 8% unlocked, 2%
refund); the fake pool reader is empty, so genesis/refund rows are priced from
their legs and locked/unlocked rows keep their stored values (`staleKept`).
It isolates the database write path; it does not measure Graph/RPC latency.

`bench-mixed.mjs` adds the concurrency the single-lane pass cannot see: the
real structure lane (fake Graph reader/ports), recompute-shaped single-verse
price runs, reconcile-shaped supply+dirty writes, the rollup's local 24h
volume sum (fake vault/bucket readers), four frontend readers, and periodic
long-query holders that occupy pool connections. The price lane now ingests
the current + previous hour's `VerseHourData` into `verse_volume_hour`; the
bucket writes are part of its pacer budget. It stops the writers, then
recomputes every sampled genesis verse's per-chain cap and total from the
stored legs and reports any mismatch, so a batch that wrote another verse's
values cannot pass silently.

## What is not measured

- Real subgraph/RPC latency and quotas.
- The structure lane's external reads (its reader and ports are fake); the
  mixed pass reuses seeded rows, so it measures database contention, not ingest.
- The price lane's bucket read and the rollup's vault/APR reads are fake; the
  row volume and pacing are modeled, not Graph latency.
- The HTTP recompute endpoint itself (its price half runs in-process) and the
  real callers' request rate.
- Next.js SSR or frontend traffic.
- Network latency to a managed database.
- Long-term bloat beyond the configured run duration.

## Setup on the test VPS

```bash
# Ubuntu 24.04
sudo apt-get update
sudo apt-get install -y docker.io docker-compose-v2 postgresql-client sysstat
# Node 26 and pnpm 12.28 (nvm or NodeSource). Node 26 does not bundle
# corepack; install it first if the command is missing. Then:
node --version   # must be v26.x
corepack enable
corepack prepare pnpm@12.28.0 --activate

# from the repo checkout
pnpm install
docker compose -f docker-compose.yml -f compose.prod.yml up -d --wait postgres

export DATABASE_URL='postgres://outrun:outrun@127.0.0.1:5433/outrun_bench'
export ADMIN_URL='postgres://outrun:outrun@127.0.0.1:5433/postgres'
export BENCH_ALLOW_DESTRUCTIVE=1

# 1M verses = 3,000,000 verse_metrics rows; the migration carries the
# per-table autovacuum settings, so no extra SQL step is needed
bash bench/prepare-db.sh
```

`prepare-db.sh` drops and recreates the bench database. Never point it at a
database you care about.

## Run the matrix

```bash
# first pass: 5 minutes per rate
DURATION_SEC=300 bash bench/run-target.sh

# final pass: 20 minutes per rate, crosses the 15-minute checkpoint interval
DURATION_SEC=1200 bash bench/run-target.sh
```

Useful overrides:

```bash
SEED_ROWS=3000000     # 1M verses
CANDIDATES=50000      # active window per round
RATES="500 1000 2000 5000"
VACUUM_BETWEEN=0      # skip the FULL VACUUM between rates (faster, dirtier reads)
SKIP_PREPARE=1        # reuse the current bench DB
RUN_RAW=1             # also run the raw 4-worker batched write
```

Results land in `bench/results/<timestamp>/`:

- `commit.json` — fsync cost;
- `read-idle.json` — idle read baseline;
- `lane-<rate>.jsonl` — one JSON line per rate;
- `metrics-<rate>-before/after.json` — dead tuples, checkpoints, deadlocks, WAL;
- `host.txt`, `prepare.log`.

`VACUUM (FULL)` between rates rewrites both tables: it needs free disk roughly
the size of the tables and an exclusive lock. Set `VACUUM_BETWEEN=0` for a quick
pass; keep it on when comparing read latency.

`pg_stat_bgwriter` and `pg_stat_wal` are cluster-wide, not per database. On the
dedicated test box that is the whole workload; diff before/after snapshots
rather than reading the absolute values.

## Run the mixed workload

The matrix measures the price writer alone. The mixed pass runs it beside the
real structure lane and recompute/reconcile-shaped writers, with frontend
readers and long-query holders competing for the worker pool:

```bash
# 30 minutes, production pool (8)
BENCH_ALLOW_DESTRUCTIVE=1 POOL_MAX=8 DURATION_SEC=1800 OUT=bench/results/mixed-pool8 bash bench/run-mixed.sh

# 10 minutes with the old pool (4) for comparison
BENCH_ALLOW_DESTRUCTIVE=1 POOL_MAX=4 DURATION_SEC=600 OUT=bench/results/mixed-pool4 bash bench/run-mixed.sh
```

Defaults: `RATE=2000`, `CANDIDATES=50000`, `STRUCTURE_VERSES=2000` every
`STRUCTURE_INTERVAL_MS=30000`, `RECOMPUTE_PER_SEC=10`, `RECONCILE_PER_SEC=20`,
`READERS=4`, `LONG_SCANS=3` holding a pool client for 2 s every 20 s,
`ROLLUP_INTERVAL_MS=60000`, `CHECK_SAMPLE=5000`. `PREPARE=1` rebuilds the
database first; by default the script reuses it and runs `VACUUM (FULL,
ANALYZE)` on the tables. Every mode requires `BENCH_ALLOW_DESTRUCTIVE=1`:
the pass zeroes stored 24h volumes and truncates the APR state.

The run stops the writers between rounds (no mid-batch abort), then recomputes
each sampled genesis verse's per-chain cap and total from the stored legs. It
reports `consistency.mismatches` and exits non-zero if any remain, so a batch
that crossed verses or chains fails the run.

## Bucket path

The price lane's ingestion is measured by the matrix/mixed passes; the rollup
sum and the daily 25h repair are isolated by:

```bash
BENCH_ALLOW_DESTRUCTIVE=1 H=50000 RATE=2000 node bench/bench-buckets.mjs
```

It truncates the bench database's bucket/dirty tables, seeds `H × 25` hourly
buckets, runs one rollup round (local sum, writes, prune) and one reconcile
round with a 25h bucket reader whose every `CHANGE_EVERY`-th row drifts by one
unit, then reports seconds, rows, repaired buckets and the price-dirty rows.
`READ_RATE` sets the reconcile's read pacer (default disables pacing so the DB
path is measured; set `2000` to include the external-read budget). The full
reconcile lane runs with an empty fake Graph/ports, so its other phases report
`partial`/`errors`; the bucket read, repaired rows and wall time are the
measurement.

`bench-pool.mjs` isolates the connection-acquisition behavior:

```bash
node bench/bench-pool.mjs 4 8
```

It holds `min(HELD, max - 1)` clients with `pg_sleep` for the realistic round
and measures probe latency/failures with `connectionTimeoutMillis=1s`, then
repeats with all clients held for saturation.

`bench-apr.mjs` measures one rollup APR sweep round (up to 50 pages × 1000
vaults) with a fake 1:1 vault→verse reader and the real database:

```bash
BENCH_ALLOW_DESTRUCTIVE=1 RATE=1000000 H=50000 node bench/bench-apr.mjs   # statement cost, pacing off
BENCH_ALLOW_DESTRUCTIVE=1 RATE=2000 H=50000 node bench/bench-apr.mjs      # production: pacer-bound
```

It clears the bucket/APR state and zeroes stored volumes so the round exercises
the sweep path only. A round whose rows change is pacer-bound at H/RATE
seconds; a weekly re-sweep of unchanged rows measures the statement cost.

## What to look at

| Metric                                                      | Healthy                                                                                                                                                                                                                                                                                       |
| ----------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `rowVersionsPerSec` at rate R                               | 0.85–0.95 × R; the first slot is immediate, the rest are paced                                                                                                                                                                                                                                |
| read p99 during writes                                      | within +20% of `read-idle.json`                                                                                                                                                                                                                                                               |
| `n_dead_tup` after a run                                    | near the per-table autovacuum trigger: 2% of live rows + 1000 (migration 016). A post-run snapshot above ~5% means autovacuum is falling behind; 20% is the stock trigger this setting replaces, not a target. One snapshot is noisy — the real evidence is the trend plus `last_autovacuum`. |
| `checkpoints_req`                                           | mostly stable; growth means WAL is forcing checkpoints                                                                                                                                                                                                                                        |
| `deadlocks`                                                 | 0; any growth is a lock-order bug                                                                                                                                                                                                                                                             |
| `wal_bytes` per second                                      | compare with the disk's write bandwidth                                                                                                                                                                                                                                                       |
| run duration                                                | a price round at rate R over H active verses is `4H/R` seconds; it must fit in 600 s with margin                                                                                                                                                                                              |
| read p99 during writes                                      | the query budget, not a ratio: p99 stays in the low milliseconds (measured 0.5–2.2 ms with 4 readers) and errors stay 0. The old “+20% of idle” check is a sanity check, not an SLO; on a ~1 ms baseline, +20% is smaller than timer noise.                                                   |
| mixed `consistency.mismatches`                              | 0; a non-zero count means a batch wrote the wrong row                                                                                                                                                                                                                                         |
| mixed writer `errors` (price/structure/recompute/reconcile) | 0 with the production pool (8); the 4-connection run shows the failures the extra headroom absorbs                                                                                                                                                                                            |
| mixed `log.error`                                           | only expected transient failures; any batch write failure should be attributable to the injected long scans                                                                                                                                                                                   |
| mixed rollup                                                | the local sum writes every round; the fake vault reader reports a fresh head, so the APR gate stays green                                                                                                                                                                                     |
| bucket-path rollup                                          | local sum writes H volume rows at R; `upsertedBuckets` 0 when the local window is covered                                                                                                                                                                                                     |
| bucket-path reconcile                                       | `priceDirtyRows` equals `changedBuckets`; unchanged rows produce no writes                                                                                                                                                                                                                    |
| APR sweep                                                   | a changed-row round is pacer-bound at H/RATE; a no-change round is statement-bound (100-row batches, not one statement per vault)                                                                                                                                                             |

## Interpreting the pacer

`src/pacing.ts` reserves a slot per row version and returns when the slot
starts. The first call is immediate; in steady state the process starts writes
at the configured rate. A write that takes longer than its slot is work-bound,
not pacer-bound; that is why `rowVersionsPerSec` can sit below the nominal rate.

`billedRows` in `lane-<rate>.jsonl` is the lane's own pacer accounting, not an
assumption: it is the exact number of row versions the lane wrote.

## Safety

- The scripts connect only to `DATABASE_URL`; the seed refuses non-local hosts.
- The HTTP recompute endpoint is not exercised; the mixed pass runs its price
  half in-process. Every external reader is fake, so no production token or
  subgraph URL is needed.
- `prepare-db.sh` and every mutating `.mjs` bench script (`bench-commit`,
  `bench-write`, `bench-write-batch`, `bench-price-lane` in write mode,
  `bench-apr`, `bench-buckets`, `bench-mixed`) require
  `BENCH_ALLOW_DESTRUCTIVE=1`. The read-only probe (`bench-price-lane.mjs 0 ...`)
  and `bench-pool.mjs` do not write.
