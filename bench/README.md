# Target-machine benchmarks

These scripts answer one question: **what does the Outrun write path do on the
box we intend to rent?** They are not a general-purpose load generator.

Target box: 4 vCPU / 8 GB RAM / 160 GB local NVMe, Ubuntu 24.04, Postgres 16 in
Docker, Node 26, pnpm 11.24.

## What is measured

| Script | Measures |
| --- | --- |
| `bench-commit.mjs` | commit/fsync latency with `synchronous_commit` on/off |
| `bench-write.mjs` | per-verse write shape (3-chain UPDATE + upsert), read probe |
| `bench-write-batch.mjs` | batched write shape (100 verses per statement), 1–8 workers |
| `bench-price-lane.mjs` | the real `runPriceLane` with a fake Graph reader, read probe, actual pacer billing |

The read probe is the frontend's ranking query, including the
`market_cap_uasset IS NOT NULL` predicate so it can use
`verse_totals_market_cap`.

The lane bench uses fake Graph data: every seeded verse is an active candidate,
and the seed is all genesis-stage rows, so no pool read is performed. It
isolates the database write path; it does not measure Graph/RPC latency.

## What is not measured

- Real subgraph/RPC latency and quotas.
- Recompute bursts and concurrent lanes (the lane bench is a single writer).
- Next.js SSR or frontend traffic.
- Network latency to a managed database.
- Long-term bloat beyond the configured run duration.

## Setup on the test VPS

```bash
# Ubuntu 24.04
sudo apt-get update
sudo apt-get install -y docker.io docker-compose-v2 postgresql-client sysstat
# Node 26 and pnpm 11.24 (nvm or NodeSource), then:
node --version   # must be v26.x
corepack enable
corepack prepare pnpm@11.24.0 --activate

# from the repo checkout
pnpm install
docker compose -f docker-compose.yml -f bench/compose.target.yml up -d --wait postgres

export DATABASE_URL='postgres://outrun:outrun@127.0.0.1:5433/outrun_bench'
export ADMIN_URL='postgres://outrun:outrun@127.0.0.1:5433/postgres'
export BENCH_ALLOW_DESTRUCTIVE=1

# 1M verses = 3,000,000 verse_metrics rows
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

## What to look at

| Metric | Healthy |
| --- | --- |
| `rowVersionsPerSec` at rate R | 0.85–0.95 × R; the first slot is immediate, the rest are paced |
| read p99 during writes | within +20% of `read-idle.json` |
| `n_dead_tup` after a run | < 10% of live tuples on `verse_metrics` |
| `checkpoints_req` | mostly stable; growth means WAL is forcing checkpoints |
| `deadlocks` | 0; any growth is a lock-order bug |
| `wal_bytes` per second | compare with the disk's write bandwidth |
| run duration | a price round at rate R over H active verses is `4H/R` seconds; it must fit in 600 s with margin |

## Interpreting the pacer

`src/pacing.ts` reserves a slot per row version and returns when the slot
starts. The first call is immediate; in steady state the process starts writes
at the configured rate. A write that takes longer than its slot is work-bound,
not pacer-bound; that is why `rowVersionsPerSec` can sit below the nominal rate.

`billedRows` in `lane-<rate>.jsonl` is the lane's own pacer accounting, not an
assumption: it is the exact number of row versions the lane wrote.

## Safety

- The scripts connect only to `DATABASE_URL`; the seed refuses non-local hosts.
- The API/recompute path is not involved; no production token or subgraph URL
  is needed (the lane bench injects a fake reader).
- `prepare-db.sh` requires `BENCH_ALLOW_DESTRUCTIVE=1`.
