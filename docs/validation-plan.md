# Production validation plan

Measurements that need real chain/subgraph data or the production HTTP path.
Each entry states the question, the method, the metric, and the decision rule.
Keep this list current: when an entry is decided, record the outcome and remove
the instrumentation note.

## Instrumented now, awaiting production data

### Bucket repair age histogram

- **Question**: how old are the buckets the daily repair actually changes? This
  decides whether a shorter repair cadence (6 h) buys real freshness.
- **Instrumentation**: after a chain pass that repaired at least one bucket, the
  reconcile lane logs `msg: "reconcile hour-bucket repair"` with
  `{ repaired, bucketAge: { lt2h, 2to6h, 6to12h, 12to24h, gte24h } }`, where age
  is `now − bucket hour start`. Bands are defined in
  `src/lanes/reconcile.ts` (`bucketAgeBand`).
- **Sample**: at least 2 weeks of production logs (4 weekly cycles).
- **Decision rule**: a shorter cadence is justified only when the product
  commits to a correction SLO tighter than 24 h **and** the distribution shows
  the affected buckets are more than a negligible tail. Compare the absolute
  count of ≥6 h repairs with the number of verses whose displayed 24 h volume
  can change, then weigh it against the measured cost of an extra pass (at
  100k active verses/hour × 3 chains: ~$4.5/month of Graph queries, ~12 min of
  database replay and ~62 min of read pacing per pass). Without that SLO, keep
  the daily pass; the histogram is the evidence to revisit it. If the decision
  is to tighten, prefer an hourly last-4-hour pass (96 H/day) over four 25 h
  passes (100 H/day): it fixes the common late correction within ~1 h and
  leaves only old corrections to the daily pass.
- **Cost reference**: four 25 h passes at 100k active verses/hour × 3 chains is
  ~30M bucket rows/day: ~47 min of database replay plus ~4.2 h of read pacing.

## Pending with real dependencies

### Real subgraph latency and quotas

- **Question**: do page latency, 429/5xx responses, or subgraph indexing lag
  push a price round past its 600 s interval?
- **Method**: run with real endpoints; collect lane round durations from
  `pnpm health` and the worker logs, graph error/backoff logs, and per-lane
  page counts for one week (the cost model in `docs/spec.md` covers the bucket
  path only; structure/treasury reads are not measured yet).
- **Decision**: if rounds approach the interval, or 429s appear, reduce the
  cadence pressure or move the read pacing into pagination instead of billing
  after the fetch.

### Real RPC latency and failover

- **Question**: do thresholds, supplies, and treasury balance reads fit their
  round budgets with the configured public RPC lists, including failover?
- **Method**: run with real endpoints for one week; measure per-lane round
  durations and error counts; exercise one dead endpoint per chain.
- **Decision**: replace public endpoints with a dedicated provider and/or
  adjust the lane cadence. Contract addresses and chain IDs are already aligned
  with `OutrunDapp`.

### HTTP recompute endpoint under load

- **Question**: does the synchronous endpoint stay inside the client's 2.5 s
  cap at the expected call rate, including mixed writer load?
- **Method**: drive the real server on 127.0.0.1:4176 with the token, at
  constant and burst profiles; measure p50/p95/p99, status codes, and timeouts.
- **Decision**: if p95 approaches 2.5 s, evaluate an async queue; otherwise
  keep the synchronous contract.

### Recovery drill

- **Question**: can the derived tables be rebuilt end to end, and how long does
  it take to reopen the `backfill_done` gate and report healthy?
- **Method**: on a disposable database, truncate the derived tables, clear
  `hour_bucket_state`, `rollup_apr_state`, the per-chain `sync_state`, and the
  `reconcile-start`/`reconcile-lane` heartbeat rows; run `pnpm backfill` plus
  one worker/reconcile cycle; measure time to `pnpm health` ok and spot-check
  row consistency.
- **Decision**: this is a runbook validation; record the measured time.

### WRITE_RATE revalidation (3000 / 4000)

- **Question**: does the target box sustain a higher shared write budget with
  the current batch shapes?
- **Method**: the mixed benchmark on the target, 1200 s per rate, fresh
  database, production pool size.
- **Decision**: raise `WRITE_RATE` only if writer errors and deadlocks are 0,
  consistency mismatches are 0, read p99 stays acceptable, and price/rollup
  rounds fit their intervals with margin.

### APR sweep at 1M vaults

- **Question**: the weekly sweep visits up to 50 pages × 1000 vaults per round;
  at 1M vaults it needs 20 rounds. How long does a round take and how does it
  affect the pool?
- **Method**: extend `bench-apr.mjs` to drive a full sweep (multiple rounds)
  with pool holders and the production rate.
- **Decision**: adjust the page budget or batch size if a round competes with
  price/recompute latency.

### Reorg deletions in the 25h repair

- **Question**: does graph-node ever remove a `VerseHourData` row inside the
  retention window (a reorg revert), and how long does the local row overstate
  the 24h volume?
- **Current behavior**: the repair upserts changed values. A bucket the
  subgraph no longer returns is not deleted locally; it leaves with the 25h
  prune, so a reverted trade can overstate volume for up to ~25h.
- **Method**: watch reorg/indexing-error logs and compare a reverted bucket's
  local value with the subgraph within the window. This is rare to observe;
  treat it as a known bound rather than a routine failure.
- **Decision**: if deletions are observed in practice, extend the repair to
  reconcile deletions (a temporary key table per pass joined against the local
  window); otherwise keep the prune as the deletion path.

### Reconcile memory at scale

- **Question**: the 25h repair (and the rollup bootstrap fill) materialize the
  whole window in memory because the shared reader returns an array. The read is
  per chain: at the 250–300k-verse capacity (~125–150k hourly active per chain)
  one chain's 25h window is ~3–4M rows, below the 5M rows already exercised on
  the 8GB box. A raised `WRITE_RATE` or a ~1M-hourly-active deployment would
  reach ~12–25M rows per chain.
- **Method**: seed H=500k/1M buckets (`bench-buckets.mjs`) and record the
  reconcile process RSS; or instrument the reader's peak array size.
- **Decision**: if RSS approaches the box limit, convert the bucket reader to a
  page callback and process the repair page by page instead of accumulating.

### Long-run soak and bloat

- **Question**: do dead tuples, table size, checkpoints, or WAL growth drift
  over a week of steady writes?
- **Method**: 7-day mixed run with daily metric snapshots (`bench/sql/metrics.sql`).
- **Decision**: tune autovacuum/checkpoint settings or batch sizes if dead
  tuples trend above the per-table trigger or checkpoints become request-driven.


### Read-only Metrics API acceptance

- **Question**: does API mode match the direct-Postgres fallback and stay inside
  the latency/RPC budget before Vercel production cutover?
- **Method**: run the Dapp `db` and `api` modes against the same seeded database
  with `sync_state.backfill_done = true` and a fresh `worker` heartbeat across
  the parameter matrix (3 chains × 4 stages × all 10 sorts × asc/desc ×
  multi-page cursors, empty-page fallback, unpriced asset); verify identical row
  order and `nextCursor` boundaries. Staging checks: API p95 <1 s, response size
  bounded, `outrun_ro` rejects writes, Cloudflare Access rejects unauthenticated
  requests, `/memeverse/explore` API mode issues zero `priceOf` RPC calls, and
  price feed reads stay ≤2/min with negative caching during an outage.
- **Decision**: block production cutover if parity differs, if the gate/heartbeat
  downgrade is not silent, or if pool/latency budgets are exceeded.

## Planned benchmark scripts

| Script | Measures | Status |
| --- | --- | --- |
| `bench-price-lane.mjs`, `bench-mixed.mjs`, `bench-buckets.mjs`, `bench-pool.mjs`, `bench-apr.mjs` | write path, mixed load, bucket path, pool acquisition, APR sweep | exist |
| `bench-http-recompute.mjs` | real endpoint, concurrent/burst recompute, p50/p95/p99, error classes | to write |
| `bench-graph-replay.mjs` | recorded subgraph pages replayed at production latency; round time under real read cost | to write |
| `bench-apr-sweep.mjs` | full weekly sweep at 1M vaults, round wall time, statement rate, pool impact | to write (or extend `bench-apr.mjs`) |
| `bench-soak.sh` | 7-day mixed run with daily metrics and health snapshots | to write |
| `bench-recompute-burst.mjs` | Poisson burst profile matching frontend calls instead of a constant rate | optional |

## Outcomes

| Date | Item | Decision |
| --- | --- | --- |
| — | — | — |
