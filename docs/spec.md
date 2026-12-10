# OutrunBackend — system specification

This document describes the system as it currently is. It is not a plan and not
a history. Code and tests are the executable contract; `AGENTS.md` states the
rules for changing them.

## 1. Role and consumers

OutrunBackend materializes the verse metrics the site displays into a shared
Postgres database and exposes a loopback refresh endpoint. It does not import
the frontend at runtime; chain facts live in `config/chains.json`.

Consumers:

- The site reads `verse_metrics`, `verse_totals`, `sync_state`, and
  `service_heartbeat` read-only (`OutrunDapp/lib/data/metrics-repository.ts`).
- The site's write path calls `POST http://127.0.0.1:4176/recompute` with the
  `x-recompute-token` header and `{ chainId: number, verseId: decimal string }`.
  Success is `200 { ok: true }`. The client waits 2.5 s and ignores failures.

The derived tables are not the source of truth. They are rebuildable from
onchain/subgraph reads by `pnpm backfill` plus one worker/reconcile cycle.

## 2. Data model

| Table | Grain | Contents |
| --- | --- | --- |
| `verse_metrics` | `(chain_id, verse_id)` | per-chain market value and cap, local supply, stage/progress, structure columns, sort keys |
| `verse_totals` | `verse_id` | cross-chain market cap, size, `omni_*`, `volume_uasset_24h`, `staking_apr`, `treasury_*` |
| `verse_volume_hour` | `(verse_id, chain_id, hour_start)` | hourly `VerseHourData` bucket, 25 h retention |
| `hour_bucket_state` | `chain_id` | monotonic `through_hour` ingestion cursor |
| `dirty` | `(chain_id, verse_id, lane)` | bounded retry queue (attempts, backoff) |
| `sync_state` | `chain_id` | backfill cursor/finished and the `backfill_done` gate |
| `service_heartbeat` | `id` | worker/lane beats and the worker note |
| `rollup_apr_state` | `chain_id` | APR watermark, sweep cursor/head, failure counter |

Units and null semantics:

- Amounts are uAsset 18-decimal base units in `numeric(78,0)`; the code keeps
  the whole path in `BigInt` and never goes through `Number` or floats.
- `progress_sort` is a 0–100 percentage (6 dp); `staking_apr` is a ratio (the
  site multiplies by 100); `treasury_usd` is USD with 6 dp.
- Unknown is `NULL`, never `0` or an approximation. `size_uasset` NULL means
  never computed. A true zero is stored as `0` only where the schema defines it
  (e.g. `volume_uasset_24h`, an empty `treasury_assets`).
- A cross-chain market cap is the sum of the readable chains; a failed chain is
  skipped, and a round with no readable chain keeps the stored value.
- `treasury_usd` is NULL when a held whitelisted asset has no price (no partial
  sum); zero-balance assets are omitted from `treasury_assets`.
- `dirty` retries with backoff up to 5 attempts; after that lanes stop taking
  the row and `pnpm health` reports it.
- `sync_state.backfill_done` is per chain and opens only. The site requires
  every configured chain true, a fresh worker heartbeat, and a worker note that
  is null or has `ok !== false`.
- `verse_id` crosses SQL/JSON as a decimal string and stays `bigint` in code.

Cross-repo ABI (tables, columns, types, units, recompute protocol) changes must
update the frontend code and tests in the same change.

## 3. Processes and lanes

| Process | Role |
| --- | --- |
| `src/worker.ts` | the single resident writer: lane schedules, startup readiness probe, 30 s heartbeat, advisory lock, loopback recompute server |
| `src/backfill.ts` | resumable batch writer with its own cursor; run manually |
| `src/health.ts` | read-only snapshot; exit 0 healthy, 2 unhealthy, 1 probe failure |
| `src/seed.ts` | synthetic seed; refuses non-local databases by default |

| Lane | Cadence | Owns |
| --- | --- | --- |
| structure | 5 min | verse identity/structure columns, `local_supply`, `omni_*` |
| price | 10 min | `local_market_value_uasset`, `chain_market_cap_uasset`, `market_cap_uasset`; ingests the current + previous hour bucket |
| rollup | 1 h | `volume_uasset_24h`, `staking_apr` |
| treasury | 20 min | `treasury_assets`, `treasury_usd`, `treasury_as_of` |
| reconcile | 24 h | sampled verification, missing-row inserts, daily `local_supply` re-read, 25 h bucket repair |

Every lane writes only the columns it owns. Cross-lane problems are queued as
`dirty(lane)` instead of being written directly. `recompute` feeds the target
verse through the real structure/price lanes with a scoped dirty store; it is
not a second write implementation.

## 4. Read paths and freshness

**price.** Every round reads `VerseHourData` for the current hour and the last
complete hour, aligned to hour starts (`windowSince = hourStart − 1h`). The same
read is the write source for `verse_volume_hour`, value-guarded so a replay
rewrites nothing. A persisted cursor fills older 25 h history in 6 h chunks
after a start or outage, advancing one chunk per round; that cursor is the
ingestion-coverage signal. `recompute` passes `ingestHourBuckets: false` and
neither fills nor advances the cursor.

**rollup.** Volume is a local sum of `verse_volume_hour` over the trailing 24 h
plus the current partial bucket. A Graph read happens only when a chain's
ingestion cursor is behind the last complete hour (fresh database or outage),
and it reads only the gap. A quiet hour with no bucket rows is fully ingested
and does not trigger a read. The lane commits the volume writes, then prunes
buckets older than 25 h. APR is change-driven from `Vault.lastRateAt`; a
bounded page sweep covers the backlog and is redone weekly.

**reconcile.** Once a day it re-reads the 25 h bucket window, compares values,
writes only the changed rows, and queues each repaired verse as `dirty(price)`
in the same statement as the value write. A bucket the subgraph no longer
returns is not deleted by this pass; it leaves with the 25 h prune. The lane
also performs the sampled structure/supply verification and inserts rows the
lanes never saw.

Freshness under normal operation:

| Data | Bound |
| --- | --- |
| new price/market cap for a verse that trades | one price round (10 min) |
| new 24 h volume | one rollup round (1 h) |
| a late bucket correction within ~1 h of the hour close | one price round (≤10 min after it appears) |
| a bucket correction older than that | the daily repair (≤24 h) |
| APR from a changed vault | one rollup round (1 h) |

The daily repair logs the age histogram of the buckets it fixes
(`reconcile hour-bucket repair`); that histogram, not a guess, decides whether a
shorter repair cadence is warranted (see `docs/validation-plan.md`).

## 5. Write path

**Pacer.** One process-wide limiter (`WRITE_RATE`, default 2000 row
versions/s) is shared by every lane. Billing is per row version (a statement's
`rowCount`, not verses). Each call reserves its budget on a monotonic schedule
in 32-row slices; the first call is immediate, idle time grants no burst, and a
write that overruns its slot is not penalized.

**Batch shapes.**

| Writer | Statement |
| --- | --- |
| price metrics | one `UPDATE … FROM (VALUES …)` for up to 100 verses |
| price totals | one multi-row insert/upsert per batch |
| rollup volume | one `UPDATE … FROM (VALUES …) RETURNING` per 100 verses |
| rollup APR | one `UPDATE … FROM (VALUES …) RETURNING` per 100 vaults |
| bucket ingestion / repair | one upsert per 500 rows, value-guarded |

**Failure policy.** A failed batch is retried one row at a time only for a
row-scoped data/integrity error (SQLSTATE class 22/23), which isolates the bad
row. Any other failure — connection loss, shutdown, statement timeout, schema
drift, unknown — aborts the round; the next tick recomputes the same unit. A
deadlock is retried once by `queryWithRetry`. This keeps one systemic failure
from turning into one slow failure per row.

**Pool.** All pools use `statement_timeout = 5 s` and
`connectionTimeoutMillis = 1 s`; the worker pool is `max = 8`, shared by the
five lanes and loopback recompute. Long scans use `queryLong` (120 s,
`SET LOCAL jit = off`).

## 6. Capacity and Graph cost

Measured on the target box (4 vCPU / 8 GB, Postgres 16, Node 26), mixed
workload at 2000 rows/s: 99 % pacer duty, frontend read p99 1.7 ms, 0 writer
errors, 0 deadlocks, consistency 0/5000 mismatches, dead tuples below 1 %.

A price round writes one `verse_metrics` row per landed chain, one
`verse_totals` row per written verse, and the changed bucket rows. With three
landed chains that is roughly `4 × W + B`, where `W` is the verses written and
`B` the changed bucket rows. At 50k candidates a round measures about 100 s at
2000 rows/s. Linear extrapolation and the shared budget put the practical
ceiling at roughly 250–300k active verses (the de-duplicated 2 h window) at
`WRITE_RATE=2000`. Raising the rate requires a new mixed pass on the target.

Graph reads for the bucket path, where **H = one active verse-hour across the
configured chains** (the bucket rows one active verse produces in one hour):

| Reader | Rows/day |
| --- | --- |
| price lane (2 h window × 144 rounds) | 288 H |
| rollup steady state | 0 (a tick that beats the price lane's post-boundary fill reads that 1 h gap) |
| daily reconcile (25 h) | 25 H |
| total | 313 H |

Requests are `rows / 1000` (the subgraph page cap). The rollup row is 0 on a
steady round; a rollup tick that precedes the price lane's post-boundary fill
reads that 1 h gap, up to 24 H/day if every tick loses the race. With three
chains per active verse:

| Active verses/hour | Requests/day | $/month* |
| --- | --- | --- |
| 10k | 9,390 | $3.6 |
| 50k | 46,950 | $26 |
| 100k | 93,900 | $54 |

\* At The Graph's published $2 per 100,000 queries after the first 100,000
free each month. The table covers the bucket path only. The structure lane's
changed-`Verse` reads and the treasury governor reads scale with onchain
activity and are not included (the benchmark fakes those readers); the APR
vault reads are bounded by the sweep page caps (about 4,000 requests/day at 1M
vaults, code-derived). Verify against the actual billing dashboard before
treating these as an SLO.

## 7. Operations

- **Single writer.** The worker holds an advisory lock; a second worker exits
  78 (`EX_CONFIG`). Losing the lock session exits 1 immediately. Deployments
  stop the old instance before starting the new one; supervisors must not
  auto-restart exit 78.
- **Migrations** are append-only `migrations/*.sql` applied by a patched
  `node-pg-migrate` whose ledger order is insertion order. Run them with no
  lane writing (stop the worker), then start the worker and run
  `pnpm backfill` once.
- **Rebuild.** Truncate `verse_metrics`, `verse_totals`, `verse_volume_hour`,
  clear `hour_bucket_state`, `rollup_apr_state`, the whole per-chain
  `sync_state` rows, and the `reconcile-start`/`reconcile-lane`
  `service_heartbeat` rows; then `pnpm backfill` and one worker/reconcile
  cycle. Clearing the reconcile rows releases the daily gate and its rotation
  cursors, so the cycle actually runs instead of skipping for a day.
- **Health.** `pnpm health` is healthy when the indexer is ready, the worker
  heartbeat is fresh, no chain lags, and every lane is within 2× its cadence
  with no `lastError`. Data-quality counters do not flip `ok`.
- **Shutdown.** SIGINT/SIGTERM abort the lanes and let the round reach a
  checkpoint; `SHUTDOWN_GRACE_MS` (30 s) is the hard exit.

## 8. Verification

`pnpm typecheck && pnpm test` is the gate. Database suites run when
`DATABASE_URL_TEST` is set and share one database with
`fileParallelism: false`.

Benchmarks and their interpretation live in `bench/README.md`:
`bench-price-lane`, `bench-mixed`, `bench-buckets`, `bench-pool`,
`bench-apr`, plus the rate matrix runner. Production-only measurements are
tracked in `docs/validation-plan.md`.
