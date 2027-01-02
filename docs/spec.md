# OutrunBackend — system specification

This document describes the system as it currently is and calls out the
production deployment target wherever it differs from the current
implementation. It is not a history. Code and tests are the executable
contract; `AGENTS.md` states the rules for changing them. This is the single
system document: README is onboarding, AGENTS is the rules sheet.

## 1. Role and consumers

OutrunBackend contains the verse-metrics runtime and the Season 1 claim
runtime. The metrics runtime materializes the verse metrics the site displays
into Postgres, exposes a loopback refresh endpoint, and runs a loopback
read-only Metrics API behind Cloudflare Tunnel + Access (§14); the direct
Postgres read adapter remains the local/self-hosted fallback. The airdrop runtime
exposes `/v1/airdrop/*` through a separate Airdrop API, signer, and
reconciliation process boundary documented in §12. Neither runtime imports the
frontend; metric chain facts live in `config/chains.json`, and claim chain
configuration comes from `AIRDROP_*` environment variables.

Consumers:

- Production Dapp (Vercel) calls the read-only Metrics API over HTTPS through
  Cloudflare Tunnel + Access. The API reads `verse_metrics`, `verse_totals`,
  `sync_state`, and `service_heartbeat` with a read-only Postgres role and
  returns bounded raw ranking rows, prices, and `rankedAssets`; Dapp signs and
  verifies its own cursor (`CURSOR_SECRET`) and posts validated boundary
  segments. The Vercel process receives no `DATABASE_URL`; the direct
  read-only Postgres adapter in `OutrunDapp/lib/data/metrics-repository.ts`
  remains for local/test and self-hosted fallback.
- The site's write path calls a configurable recompute URL
  (`OUTRUN_RECOMPUTE_URL`; default `POST http://127.0.0.1:4176/recompute`) with
  `x-recompute-token` and `{ chainId: number, verseId: decimal string }`.
  Success is `200 { ok: true }`. The client waits 2.5 s and ignores failures.
  Production Vercel reaches the endpoint through Cloudflare Tunnel + Access.
- The Dapp server calls the loopback-bound Airdrop API `/v1/airdrop/*` through
  Cloudflare Tunnel + Access. Browsers never call it directly and never receive
  `AIRDROP_API_TOKEN` or the Cloudflare Access service token. See §12.
- The Dapp server calls the loopback-bound Account API (`127.0.0.1:4178`,
  `/v1/account/health`, `/v1/referral/*`, `/v1/notify/*`) through Cloudflare
  Tunnel + Access for referral short-code mapping and Telegram notification
  binding/status/unbinding. Browsers never call it directly and never receive
  `ACCOUNT_API_TOKEN` or the Cloudflare Access service token; notify status
  responses expose only `{ enabled, bound, appDomain }`. See §13 and §15.

The derived tables are not the source of truth. They are rebuildable from
onchain/subgraph reads by `pnpm backfill` plus one worker/reconcile cycle.

## 2. Data model

| Table | Grain | Contents |
| --- | --- | --- |
| `verse_metrics` | `(chain_id, verse_id)` | per-chain market value and cap, local supply, stage/progress, structure columns, sort keys |
| `verse_totals` | `verse_id` | cross-chain market cap, size, `omni_*`, `volume_uasset_24h`, `staking_apr`, `treasury_*` |
| `verse_volume_hour` | `(verse_id, chain_id, hour_start)` | hourly `VerseHourData` bucket, 25 h retention |
| `hour_bucket_state` | `chain_id` | monotonic `through_hour` ingestion cursor |
| `dirty` | `(chain_id, verse_id, lane)` | bounded retry queue (attempts, backoff, `invalidated_at`) |
| `sync_state` | `chain_id` | backfill cursor/finished, realtime watermark, and the `backfill_done` gate |
| `service_heartbeat` | `id` | worker/lane beats, readiness, and the worker note |
| `rollup_apr_state` | `chain_id` | APR watermark, sweep cursor/head, failure counter |

Units and null semantics:

- Amounts are uAsset 18-decimal base units in `numeric(78,0)`; the code keeps
  the whole path in `BigInt` and never goes through `Number` or floats.
- `credit_interest` is the per-chain GenesisCredit-funded slice of
  `leverage_interest` (indexed from `Verse.totalCreditInterest`); it stays out
  of the Genesis launch threshold. `progress_sort` is a percentage (6 dp,
  normally 0–100) = `(genesis_raised + leverage_interest - credit_interest) /
  min_total_fund × 100`; an abnormal negative real-funds result stays a legal
  negative numeric and saturates at the `numeric(18,6)` bound;
  `staking_apr` is a ratio (the site multiplies by 100);
  `treasury_usd` is USD with 6 dp.
- Unknown is `NULL`, never `0` or an approximation. `size_uasset` NULL means
  never computed. A true zero is stored as `0` only where the schema defines it
  (e.g. `volume_uasset_24h`, an empty `treasury_assets`).
- A cross-chain market cap is the sum of the readable chains; a failed chain is
  skipped, and a round with no readable chain keeps the stored value.
- `treasury_usd` is NULL when a held whitelisted asset has no price (no partial
  sum); zero-balance assets are omitted from `treasury_assets`.
- `dirty` retries with backoff up to 5 attempts; after that lanes stop taking
  the row and `pnpm health` reports it.
- `sync_state.backfill_done` is per chain and opens only. The Metrics API
  requires every configured chain true, a fresh worker heartbeat, and a worker
  note that is null or has `ok !== false`.
- `verse_id` crosses SQL/JSON as a decimal string and stays `bigint` in code.

Cross-repo ABI (tables, columns, types, units, Metrics API response and cursor
position contract, recompute protocol) changes must update the frontend code and tests
in the same change.

## 3. Processes and lanes

| Process | Role |
| --- | --- |
| `src/worker.ts` + `src/worker/` | the single resident writer. `src/worker/runtime.ts` assembles `startWorker`: lane schedules, startup readiness probe, 30 s heartbeat, advisory lock, loopback recompute server. `status.ts`, `lifecycle.ts`, `constants.ts`, `types.ts` hold the stateless helpers and shared types; `src/worker.ts` is the entry point (real dependency assembly, signal handling, `SHUTDOWN_GRACE_MS` hard exit). |
| `src/runtime.ts` | production dependency assembly: reads `config/chains.json` once, builds viem RPC ports (per-chain `rpc.public` order, failover, `rank: false`), Graph readers, treasury readers, and the USD snapshot. |
| `src/backfill.ts` | resumable batch writer with its own cursor; run manually. |
| `src/health.ts` + `src/health/` | `snapshot.ts` builds the read-only report, `parse.ts` parses heartbeat notes, `records.ts` writes them; CLI exits 0 healthy, 2 unhealthy, 1 probe failure. |
| `src/recompute.ts` | single-verse refresh endpoint; runs the real structure/price lanes, not a second write implementation. |
| `src/metrics-api.ts` + `src/metrics/api/` | loopback read-only Metrics API (`127.0.0.1:4181`, Bearer token, no CORS); reads `verse_metrics`/`verse_totals` with the `outrun_ro` role, executes the backfill/heartbeat gate, prices cross-asset sorts, and returns raw ranking rows (§14). |
| `src/seed.ts` | synthetic seed; refuses non-local databases by default. |
| `src/config.ts` | zod-validated ENV and `chains.json` at startup; failures throw `ConfigError`. |
| `src/candle-worker.ts` + `src/candles/` | independent candle writer/read process: per-chain advisory lease and standby competition, RPC log stream/reconcile, in-memory unfinalized tail, finalized candle writes, private History API `127.0.0.1:4182`, and the worker side of the local IPC channel. It does not mount metrics lanes and does not depend on subgraph readiness. |
| `src/candle-stream.ts` + `src/candles/stream-server.ts` | independent public SSE process bound to `127.0.0.1:4183`; holds no database or server-RPC credentials and receives snapshots/bars/resets from the active `candle-worker` over bounded local IPC. |

Lane implementations live in `src/lanes/<name>/`; `src/lanes/<name>.ts`
re-exports their public surface.

| Lane | Cadence | Owns |
| --- | --- | --- |
| structure | 5 min | verse identity/structure columns, `local_supply`, `omni_*` |
| price | 10 min (`PRICE_LANE_MS`) | `local_market_value_uasset`, `chain_market_cap_uasset`, `market_cap_uasset`; ingests the current + previous hour bucket |
| rollup | 1 h | `volume_uasset_24h`, `staking_apr` |
| treasury | 20 min | `treasury_assets`, `treasury_usd`, `treasury_as_of` |
| reconcile | 24 h | sampled verification, missing-row inserts, daily `local_supply` re-read, 25 h bucket repair |

The metrics worker runs metrics lanes only; candle history and live streams are owned by `candle-worker` and `candle-stream` (§16). Every lane writes only the columns it owns. Cross-lane problems are queued as
`dirty(lane)` instead of being written directly. `recompute` feeds the target
verse through the real structure/price lanes with a scoped dirty store and
environment scanning suppressed; it is not a second write implementation.

**Ingest primitives.**

- `src/ingest/graph.ts` is a hand-written GraphQL + fetch reader. Keyset
  pagination is ordered by `(lastActivityAt, id)`; the subgraph page cap is
  1000. Using `id_gt` alone skips rows, so a timestamp group is drained before
  advancing. Verse pages also read `_meta.block.number` (the scan watermark);
  Vault pages read `_meta.block.timestamp`; bucket pages need no header. BigInt
  fields are converted once in the reader and never pass through `Number`.
  A subgraph HTTP 429 records a per-endpoint cooldown: the later of
  `Retry-After` and `x-ratelimit-reset` wins (60 s fallback, 24 h cap), and
  every Graph call and the readiness probe fail fast until it expires. The
  treasury event feed reads the head and all three feed roots in one GraphQL
  request when a persisted cursor exists; the first poll and deployment changes
  still read the head and then the feeds.
- `src/ingest/dirty.ts` is the `(chain, verse, lane)` retry queue. `takeDirty`
  does not claim; only a failed attempt calls `markDirtyFailed`, which adds an
  attempt and backs off. At `DIRTY_MAX_ATTEMPTS` (5) lanes stop taking the row
  and health reports it. `invalidated_at` keeps a new event that arrives during
  a read from being settled away.
- `src/ingest/gate.ts` derives `backfill_done` from two persisted facts:
  `backfill_cursor.finished === true` and no retryable `dirty(treasury)` row.
  The gate only opens, never closes; the worker re-derives it on every treasury
  tick.
- `src/ingest/watermark.ts` writes the realtime scan watermark and heartbeat
  rows.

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
`SET LOCAL jit = off`), including the synthetic seed's single set-based insert.
Version guards compare rows with
`readDatabaseNowPrecise()` (microsecond precision), never a JS `Date`.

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

## 7. Configuration

`src/config.ts` validates ENV and `config/chains.json` once at startup with
zod; any failure throws `ConfigError` and the process does not start. Every
runtime script reads `.env` then `.env.local` when present through
`node --env-file-if-exists=.env --env-file-if-exists=.env.local`; `.env.local`
overrides and is git-ignored. There is no dotenv dependency. The runtime
requires Node `>=26 <27`, pnpm 12.28, and Postgres 16.

### 7.1 Environment variables

Required:

| Variable | Default | Meaning |
| --- | --- | --- |
| `DATABASE_URL` | none | Postgres connection string. `.env.example` leaves it empty; fill it with the host connection string (for the compose Postgres, `postgres://outrun:<POSTGRES_PASSWORD>@localhost:5433/outrun`). The compose worker builds `postgres://<POSTGRES_USER>:<POSTGRES_PASSWORD>@postgres:5432/<POSTGRES_DB>` from the required Postgres env values. |
| `RECOMPUTE_TOKEN` | none | shared secret for `POST /recompute`; compared in constant time and never logged. |
| `SUBGRAPH_URL_<chainId>` | none | subgraph endpoint per configured chain (`SUBGRAPH_URL_421614`, `SUBGRAPH_URL_84532`, `SUBGRAPH_URL_11155111`). The ENV value wins over the entry's `subgraphUrl`; a chain with neither is a `ConfigError`. |

Optional overrides (defaults are the effective values):

| Variable | Default | Unit / meaning |
| --- | --- | --- |
| `PRICE_LANE_MS` | `600000` | ms between price-lane ticks (10 min). |
| `WRITE_RATE` | `2000` | row versions/s for the process-wide pacer; the backfill CLI's `--rate` defaults to it. |
| `RECOMPUTE_TIMEOUT_MS` | `10000` | ms per recompute request, capped at `120000`. |
| `RECOMPUTE_HOST` | `127.0.0.1` | recompute listener bind address. The compose worker sets `0.0.0.0`; the wire contract stays `127.0.0.1:4176` on the host. |
| `GRAPH_REQUEST_TIMEOUT_MS` | `15000` | ms per subgraph fetch; a hung endpoint fails the round instead of pinning a lane. |
| `PRICE_SNAPSHOT_TTL_MS` | `600000` | ms of USD price-snapshot cache lifetime; one feed read per price-lane tick. |
| `TREASURY_REVALUE_THRESHOLD_BPS` | `300` | basis points (3 %): a revaluation inside this band keeps the stored row version. |
| `TREASURY_TARGET_CYCLE_SECONDS` | `3600` | s for one full rolling pass over `verse_totals`. |
| `RECONCILE_COVERAGE_DAYS` | `30` | days for one whole-table reconcile sample cycle; sample size is `max(100, ceil(rows / days))` per chain. |

Operational variables outside `config.ts`:

| Variable | Default | Meaning |
| --- | --- | --- |
| `LOG_LEVEL` | `info` | pino level. |
| `DATABASE_URL_TEST` | `postgres:///outrun_test?host=/var/run/postgresql` (set by `tests/setup.ts` when unset) | DB suites' database; explicitly empty skips them. CI sets a TCP URL. |
| `SEED_ALLOW_REMOTE` | unset | `1` allows `pnpm seed` against a non-local database (also `--allow-remote`). |
| `OUTRUN_TAG` | `local` | image tag for the compose worker build and `up`. |

Candle RPC stream variables (read by `src/candle-worker.ts`, `src/candles/backfill.ts`, and `scripts/cutover-candles.ts`; the stream process reads only the IPC/stream subset):

| Variable | Default | Meaning |
| --- | --- | --- |
| `RPC_URL_<chainId>` | first `rpc.public` entry | dedicated server-side HTTP RPC for the chain; required in production and used only by the candle worker/backfill/cutover. |
| `WS_RPC_URL_<chainId>` | derived from `rpc.public` (`http->ws`, `https->wss`) | server-side WebSocket endpoint for `eth_subscribe('logs')`. |
| `CANDLE_API_TOKEN` | none (required) | Bearer token for the private History API; constant-time compare; production requires at least 32 characters. |
| `CANDLE_API_HOST`, `CANDLE_API_PORT` | `127.0.0.1`, `4182` | History API bind address/port; port conflict fails startup. |
| `CANDLE_API_TRUST_PROXY` | loopback host: `1`, otherwise `0` | trust the first `x-forwarded-for` hop for History API per-IP rate limiting when the loopback listener is reached through a co-located reverse proxy; set `0` to fail closed. |
| `CANDLE_IPC_TOKEN`, `CANDLE_IPC_SOCKET` | none (required), `/tmp/outrun-candle-ipc.sock` | internal IPC authentication and Unix socket path; production token at least 32 characters. |
| `CANDLE_STREAM_HOST`, `CANDLE_STREAM_PORT` | `127.0.0.1`, `4183` | public SSE bind address/port; port conflict fails startup. |
| `CANDLE_STREAM_ALLOWED_ORIGINS` | empty | exact comma-separated origin allowlist for SSE CORS; `*` is rejected. |
| `CANDLE_STREAM_TRUST_CF_CONNECTING_IP`, `CANDLE_STREAM_TRUST_PROXY` | `0`, `0` | when unset/0, proxy headers are ignored and the socket address is the client IP. |
| `CANDLE_STREAM_ASN_HEADER` | `cf-asn` | trusted-proxy ASN header used for per-ASN connection quotas. |
| `CANDLE_RECONCILE_MS`, `CANDLE_FINALITY_POLL_MS` | `60000`, `300000` | periodic HTTP log reconcile and finalized-head polling cadence. |
| `CANDLE_HEARTBEAT_MS`, `CANDLE_LEASE_POLL_MS` | `30000`, `5000` | candle-worker health heartbeat and standby/lease retry cadence. |
| `CANDLE_LOG_RANGE_BLOCKS`, `CANDLE_MAX_POOLS_PER_FILTER` | `10000`, `10` | provider `eth_getLogs` block-range and topic-sharding guardrails; also the backfill dry-run budget model. |
| `CANDLE_MAX_TAIL_BLOCKS_<chainId>` | chain `candleFinality.maxTailBlocks` | per-chain tail cap; exceeding it degrades health and caps each promotion transaction to a `maxTailBlocks`-sized chunk so the overlay catches up without deadlocking. |
| `CANDLE_STREAM_GLOBAL_MAX`, `CANDLE_STREAM_IP_MAX`, `CANDLE_STREAM_PREFIX_MAX`, `CANDLE_STREAM_ASN_MAX`, `CANDLE_STREAM_TOPIC_MAX` | `500`, `8`, `32`, `64`, `64` | connection/subscription quotas. |
| `CANDLE_STREAM_CONNECT_WINDOW_MS`, `CANDLE_STREAM_CONNECT_IP_MAX` | `10000`, `30` | per-IP connection-rate window and cap. |
| `CANDLE_STREAM_MAX_TTL_MS`, `CANDLE_STREAM_MAX_BUFFERED_BYTES` | `1800000`, `262144` | maximum connection TTL and slow-client write-buffer limit. |
| `CANDLE_STREAM_HEARTBEAT_MS`, `CANDLE_STREAM_RETRY_MIN_MS`, `CANDLE_STREAM_RETRY_MAX_MS` | `15000`, `5000`, `30000` | SSE heartbeat interval and randomized EventSource retry range. |
| `CANDLE_BACKFILL_CONFIRM_BUDGET` | unset | `1` is equivalent to `--confirm-budget` for `pnpm backfill:candles`. |

The recompute port `4176` (`RECOMPUTE_PORT`) and the shutdown grace
`SHUTDOWN_GRACE_MS` (30 s) are code constants, not environment overrides.

Metrics API process variables load only from `.env.metrics-api` and
`.env.metrics-api.local` (`.env.metrics-api.example` holds the defaults):
required `METRICS_API_TOKEN` (production ≥32 chars) and
`METRICS_API_DATABASE_URL` (`outrun_ro`; production rejects the worker
`DATABASE_URL`); optional `METRICS_API_HOST` (`127.0.0.1`), `METRICS_API_PORT`
(`4181`), `METRICS_API_DB_POOL_MAX` (`6`), `METRICS_API_MAX_IN_FLIGHT` (`12`),
`METRICS_API_SHUTDOWN_GRACE_MS` (`20000`), `METRICS_API_REQUEST_TIMEOUT_MS`
(`8000`), `METRICS_PRICE_TTL_MS` (`30000`), `METRICS_PRICE_RETENTION_MS`
(`300000`), `METRICS_PRICE_FAILURE_TTL_MS` (`10000`), `METRICS_PRICE_RPC_URL`
(optional comma-separated URLs; HTTPS in production), `METRICS_API_TOKEN_PREVIOUS` (rotation
window), `METRICS_STALE_MS` (`3600000`), `METRICS_GATE_TTL_MS` (`30000`), and
`METRICS_PROBE_TTL_MS` (`30000`).

### 7.2 config/chains.json

The manifest mirrors the OutrunDapp testnet deployments and is a cross-repo
contract. Keep it aligned with:

- Chain ids, names, environments:
  `OutrunDapp/lib/web3/chain-ids.ts` (`TESTNET_CHAIN_IDS = [421614, 84532,
  11155111]`).
- Public RPC defaults: `OutrunDapp/lib/web3/browser-rpc.ts`. `rpc.public` is
  ordered — the first entry is preferred and the rest are failover. These are
  testnet/laptop defaults; a production deployment replaces them with dedicated
  server RPCs.
- Contract addresses: `OutrunDapp/deployments/<chainId>.json`. The manifest
  carries the Memeverse-protocol set (Memeverse*, POLend, POLSplitter,
  PrincipalToken/YieldToken, OmnichainMemecoinStaker, UniswapV4PoolManager,
  UAsset.*, GenesisCredit*). OutStake-domain (`Outrun*`), faucet, and
  mock-fixture contracts are excluded. 11155111 is the registration hub
  (`MemeverseRegistrationCenter`); the two spokes carry
  `MemeverseRegistrarOmnichain`.

Copy changes manually when deployments change; never import OutrunDapp code at
runtime. `subgraphUrl` ships as an empty-string placeholder by design; the real
endpoint is `SUBGRAPH_URL_<chainId>`.

Each chain entry also carries `candleStartBlock` (the deployment block; the
candle worker/backfill refuses to scan from genesis when it is absent) and
`candleFinality` `{ mode: tag | confirmations, confirmations, blockTimeSeconds,
maxTailBlocks }`. A `tag` chain probes `eth_getBlockByNumber('finalized')` and
falls back to the conservative confirmation depth when the tag errors or is not
strictly behind latest; `confirmations` uses `latest - confirmations`.

`treasuryWhitelist` is a per-chain subset of the fixed seven-asset universe
(UUSD/UETH/UBNB/USDC/USDT/WETH/WBNB): a chain lists only assets that exist
there with a verifiable address. Each entry is
`{ symbol, address, decimals, priceFamily }` with
`priceFamily ∈ uusd | native | stable | bnb`; the mapping is fixed (UUSD and
stablecoins at par, `native` = ETH-family feed for UETH/WETH, `bnb` = BNB-family
feed for UBNB/WBNB). A missing feed is never substituted with another asset's
price.

- A held whitelisted asset with no price makes the verse's `treasury_usd` NULL;
  no partial sum is published.
- A symbol absent from every landed chain's whitelist is not counted, stays in
  `treasury_assets` for audit, and does not make the value NULL.
- A zero-balance asset is omitted; a missing asset has no entry, never a
  zero-balance placeholder.
- The current testnet entries are the three uAssets only (18 decimals).
- UBNB is unpriced: `UsdPriceTable.bnb` is `null` and
  `src/prices/usd-snapshot.ts` has one native/ETH feed reader. Pricing it
  requires a `bnbUsdFeed` config and a second aggregator reader; a BNB feed
  address in `chains.json` is not read.
- The native family is priced only on 11155111:
  `NATIVE_FAMILY_CHAIN_ID = 11_155_111`. The 421614 `nativeUsdFeed` is carried
  but not read. A second native family requires moving the chain id into
  config.
- `decimals` is a configuration assertion: `pnpm backfill` samples each
  whitelisted asset's on-chain `decimals()` once per chain and marks
  `omni_complete = false` when a successful read returns a non-18 value; a
  failed read is logged only.

## 8. Deployment

Local and self-hosted deployment runs two containers on one host:

| Service | Image / build | Notes |
| --- | --- | --- |
| `postgres` | `postgres:16-alpine` | volume `pgdata`, healthcheck `pg_isready -U $$POSTGRES_USER -d $$POSTGRES_DB`, host `127.0.0.1:${POSTGRES_PORT:-5433}:5432`, `restart: unless-stopped`, json-file logs 10 MB × 3. Credentials and database come from required `POSTGRES_USER`, `POSTGRES_PASSWORD`, and `POSTGRES_DB` values; no password is hardcoded in compose. |
| `worker` | built from `Dockerfile` (`node:26-bookworm-slim`, pnpm 12.28, production deps) | only in `compose.prod.yml`; `depends_on` postgres healthy, `restart: on-failure:5`, `env_file: .env`, healthcheck `node src/health.ts --live`, json-file logs 50 MB × 10. |
| `candle-worker` | same image, `node src/candle-worker.ts` | exists in `compose.prod.yml`; `network_mode: host`, binds the History API to `127.0.0.1:4182` (`CANDLE_API_HOST`), reaches Postgres at `127.0.0.1:${POSTGRES_PORT:-5433}`, shares the `candles-ipc` volume at `/run/outrun`, `restart: on-failure:5`. |
| `candle-worker-standby` | same image, `node src/candle-worker.ts` | optional (`profiles: ["standby"]`); `network_mode: host`, shares the IPC volume, competes for the same per-chain leases and binds no port/IPC while standby. |
| `candle-stream` | same image, `node src/candle-stream.ts` | exists in `compose.prod.yml`; `network_mode: host`, binds `127.0.0.1:4183` (`CANDLE_STREAM_HOST`), shares the `candles-ipc` volume, explicit env allowlist (no database/RPC secrets). |

Compose creates one default bridge network for the remaining services: the
metrics `worker` reaches Postgres at `postgres:5432`. The candle services use
host networking so their loopback ports and shared IPC socket live on host
loopback and they reach Postgres at `127.0.0.1:${POSTGRES_PORT:-5433}`; host
commands (`pnpm migrate`, `pnpm backfill`, `pnpm health`) use the `.env`
`DATABASE_URL` at `localhost:5433`.

Ports and bind:

- `127.0.0.1:4176:4176` publishes the recompute server on host loopback only.
- Inside the container the listener binds `0.0.0.0` (`RECOMPUTE_HOST=0.0.0.0`).
  The local/self-hosted contract remains `http://127.0.0.1:4176/recompute`;
  Vercel production uses `OUTRUN_RECOMPUTE_URL` through Cloudflare Tunnel +
  Access.
- `stop_grace_period: 40s` exceeds the worker's 30 s `SHUTDOWN_GRACE_MS` hard
  exit.
- The worker healthcheck runs `node src/health.ts --live` every 60 s; exit 2 marks the
  container unhealthy. Docker's restart policy reacts to exits, not the
  unhealthy status; the external health-alert timer reports the failure.

### 8.1 Production target (Vercel frontend)

Production uses managed Postgres and separate service boundaries:

| Component | Placement | Boundary |
| --- | --- | --- |
| OutrunDapp | Vercel | Public HTTPS frontend, Preview/Staging/Production; no `DATABASE_URL` |
| Metrics VPS | 4 vCPU / 8 GB VPS | Metrics worker, read-only Metrics API and recompute server; HTTP listeners on loopback behind `cloudflared` |
| Airdrop API VPS | separate small VPS | Airdrop API on loopback behind `cloudflared`; outbound-only `airdrop-reconcile` |
| Signer Service VPS | separate private VPS | no public ingress; Airdrop API reaches it through private network + mTLS |
| Postgres | managed Postgres | TLS, backups, PITR; separate worker, Metrics API read-only, Airdrop API and Signer roles |
| Redis | Upstash Redis | shared rate-limit and short-lived state |
| KMS | AWS KMS | two asymmetric signing keys, Signer Service role only |

Cloudflare Tunnel + Access exposes only the server-to-server Metrics API,
History API (`candles-api.<domain>` -> `127.0.0.1:4182`, Access service token),
recompute endpoint and Airdrop API hostnames. The public SSE hostname
`candles-stream.<domain>` maps to `127.0.0.1:4183` without Access (browsers
cannot carry an Access service token), with Cloudflare rate limiting/WAF and
caching/transform disabled; unmatched hostnames/paths 404. The SSE origin is
the only candle origin in the Dapp `connect-src` CSP; the Dapp server proxies
History API with `CANDLE_API_TOKEN` + `CF-Access-Client-Id/Secret` and no
`DATABASE_URL`. Vercel functions present the
Cloudflare Access service token headers `CF-Access-Client-Id` /
`CF-Access-Client-Secret` and each service's application token
(`Authorization: Bearer` for Metrics API and Airdrop API, `x-recompute-token` for
recompute). Backend VPSs accept no public inbound traffic. The Vercel frontend
never connects directly to Postgres.

Dapp owns cursor encoding/signing with `CURSOR_SECRET`; the Metrics API
receives validated `position.seg` boundaries and returns raw rows plus
`prices`/`rankedAssets`. The API runs from its own `.env.metrics-api` (see
`deploy/systemd/outrun-metrics-api.service`; a container uses the worker image
with `--entrypoint node src/metrics-api.ts`). The existing compose override
remains a local/self-hosted-Postgres deployment and cannot be used unchanged
with managed Postgres because it starts a local Postgres service and overrides
the worker's `DATABASE_URL`. Production requires a separate service
definition that does not start compose Postgres.

The remote recompute client (`OUTRUN_RECOMPUTE_URL`) and the candle read path
remain production cutover gates in OutrunDapp; the read-only Metrics API is
implemented in `src/metrics-api.ts`.

The worker image entrypoint is `deploy/entrypoint.ts`. It spawns
`src/worker.ts`, forwards SIGINT/SIGTERM, and maps exit 78 (`EX_CONFIG`,
`WorkerBusyError`) to 0 after logging
`worker busy (exit 78): another instance holds the advisory lock; not restarting`.
Other exit codes pass through (`null` becomes 1), and a child killed by a signal
makes the entrypoint re-raise that signal, so real crashes still use the
platform's exponential backoff while a duplicate instance does not loop under
`restart: on-failure:5`.

Single-instance rule: the worker holds the Postgres advisory lock; a second
worker exits 78. Stop the old instance before starting the new one. Alert on
the exit-78 log line rather than the exit code.

`compose.prod.yml` carries the bench-validated 4 vCPU / 8 GB Postgres settings:
`shared_buffers=2GB`, `effective_cache_size=6GB`, `work_mem=16MB`,
`maintenance_work_mem=512MB`, `max_connections=50`, `wal_compression=on`,
`checkpoint_timeout=15min`, `max_wal_size=4GB`, `min_wal_size=1GB`, and
`shm_size=1gb`. Stock `docker-compose.yml` keeps stock Postgres settings for
local development. Per-table autovacuum for `verse_metrics`/`verse_totals` and
`verse_volume_hour` is defined in the baseline migration `001_init.sql`.

## 9. Observability

`pnpm health` prints one JSON object to stdout. Exit codes: 0 healthy, 2
unhealthy, 1 the probe itself failed. The Metrics API's authenticated
`GET /v1/metrics/health` executes `SELECT 1` on the read-only connection and
returns `503 UNAVAILABLE` when that check fails.

| Field | Contents |
| --- | --- |
| `ok` | `indexer.ready === true`, `candle.ready !== false`, `heartbeat.stale === false`, no `laggingChains`, and every lane not stale with `lastError === null`. Data-quality counters do not flip it. |
| `generatedAt` | probe timestamp. |
| `heartbeat` | `{ id, beatAt, ageSeconds, stale }` for the worker row; stale after 1 h, the same line the site uses. |
| `indexer` | `{ ready, reason, chainId, checkedAt }`; `reason` is the readiness failure cause. |
| `candle` | `{ ready, reason, checkedAt, ageSeconds, stale, chains, stream }` from the `service_heartbeat` row `id='candle-worker'`; `ready` is `null` before the first note, otherwise true only when every configured chain reports ready and the beat is fresh. Each chain carries lease/finalized/promoted/overlay/tail/barrier/WS/reconcile/finalize/RPC-budget fields plus `stream` connection/topic counts. |
| `lanes` | per lane `{ lane, beatAt, ageSeconds, intervalMs, stale, lastError, runs, skipped }`; stale past 2× cadence, and a missing row is stale only after the `worker-start` grace. |
| `reconcile` | last diff report: counts, `partial`, `partialChains`, `coverageDays`, dormant candidates. |
| `dirty` | per lane `{ lane, pending, exhausted }`; `exhausted` rows are at the 5-attempt cap. |
| `treasury` | revaluation pacing: interval, last duration, freshness, target/measured cycle, budget, cursor, price-snapshot age. |
| `treasuryEvents` | `{ errorChains, checkedAt, ageSeconds }` for the governance-event feed. |
| `chains` | per configured chain `{ chainId, backfillDone, lastActivityTs, lastActivityVerse, scannedThroughTs, updatedAt, watermarkAgeSeconds, lagging }`; `backfillDone` is the gate view. |
| `laggingChains` | chains trailing the newest watermark by more than 1 h. |
| `sortKeyNullRatios`, `verseSortKeyNullRatios` | sort keys null on more than 5 % of rows. |
| `unpricedTreasuryAssets`, `unpricedTreasuryAssetTotal` | the treasury lane's unpriced tally. |

Readiness failure is `indexer.reason`; the gate is exposed per chain as
`chains[].backfillDone` (there is no separate top-level `reason` or `gate`
field). The worker writes `service_heartbeat` row `id='worker'` every 30 s with note
`{ ok, reason, lanes }`. `lanes` maps each lane name to its last error or
`null`. `ok` is false when any lane carries a last error, is stuck in a round
past 2× its cadence, never completed a first round past that grace, or has not
completed a round past 2× its cadence; `reason` names the first failing lane.
The Metrics API reads this note's `ok` and the beat age to decide whether to keep
serving derived data; changing the note shape changes frontend behavior.

The generic lanes (structure, price, rollup) also write per-round notes
`{ intervalMs, runs, skipped, lastError, lastStartedAt, lastFinishedAt }`; the
treasury and reconcile lanes persist their own richer reports. A lane's
`lastError` folds in a treasury event-feed failure or stale poll and a partial
reconcile round, and clears on the next clean round.

Candle readiness is reported separately from the subgraph indexer probe: `candle.ready` can be true while `indexer.ready` is false, because the candle worker uses RPC logs rather than The Graph. The worker writes `id='candle-worker'` with `{ ready, reason, chains, stream, checkedAt }` every `CANDLE_HEARTBEAT_MS` while it holds at least one chain lease; a standby process writes nothing.

Alert rules:

- **Candle degraded.** `candle.ready === false`: check per-chain `reason`, `lastReconcileError`, `lastFinalizeError`, `barrierBlock`, `tailExceeded`, `wsConnected`, `finalizationMode`/`tagReliable`, and the worker logs (RPC/token values are redacted). A finalized stall, metadata barrier, RPC outage, or tail cap degrades health and pauses the affected data path rather than writing unfinalized data; a tail above the cap still promotes bounded chunks until the overlay catches up.
- **Exit 78.** The log line `worker busy (exit 78)` means a duplicate worker;
  stop one instance. Do not auto-restart it.
- **Stale lane.** `lanes[].stale === true` or `lanes[].lastError !== null`, or
  `heartbeat.stale === true`. Inspect the worker log and the lane's
  dependencies (subgraph, RPC, price feed); restart only a wedged process.
- **Gate closed.** A configured chain has `chains[].backfillDone === false`.
  The site stays out of auto mode. Run a complete `pnpm backfill`; the worker
  clears the last retryable `dirty(treasury)` on its treasury tick.
- **Indexer not ready.** `indexer.ready !== true`. The worker writes no metrics
  until the readiness probe passes; it retries with exponential backoff from
  5 s to 5 min. The probe requires the subgraph to expose `lastActivityAt`,
  `totalLeveragedDebt`, and `totalCreditInterest`, and the newest verse's
  `lastActivityAt` to be non-zero. Fix the subgraph endpoint or deployment; the
  worker recovers without a restart. The timed structure lane reuses a
  successful probe for one hour; a failed structure Graph read invalidates the
  cache so the next round probes again.

`pnpm health:alert` runs the liveness snapshot (same as `pnpm health --live`,
without the null-ratio scans) from a 5-minute host systemd timer. It pings
`HEALTHCHECK_PING_URL` on success and `<url>/fail` on failure, and optionally
POSTs the report to `HEALTH_ALERT_WEBHOOK` or Telegram
(`TELEGRAM_BOT_TOKEN` + `TELEGRAM_CHAT_ID`). The external dead-man switch
alerts when pings stop, which is what catches a dead host or timer; the script
covers `ok: false` and probe failures while the host is alive. The liveness
report returns empty `sortKeyNullRatios` / `verseSortKeyNullRatios`; run
`pnpm health` for the full report.

`pnpm health` exiting 2 is the machine-readable form of `ok: false`. The
data-quality counters (null ratios, unpriced assets, reconcile mismatches) are
information only and do not flip `ok`.

## 10. Operations

- **Migrations.** The current schema starts from one complete baseline,
  `migrations/001_init.sql`, applied by a patched `node-pg-migrate` whose ledger
  sorts by insertion order, not `run_on` (a wall-clock stamp that a backwards
  clock step can reorder). The patch is pinned to the dependency version and
  guarded by `tests/migrations.test.ts`. Before the first shared deployment,
  the baseline can still be reshaped directly with its manifest hash updated in
  the same change. A local database initialized from an earlier baseline must
  be dropped and recreated. Once a shared database retains data, migrations
  become append-only: append a new numbered file instead of deleting,
  reordering, or rewriting an applied migration.
  `migrations/.manifest.json` pins each file's SHA-256; register a new file with
  `pnpm invariants:update`, and changing a recorded file fails `pnpm invariants`.
- **No hot upgrade.** Stop the worker, run `pnpm migrate` with no lane writing,
  then start the worker and run `pnpm backfill` once. The current subgraph must
  expose `totalLeveragedDebt` and `totalCreditInterest` or the worker's
  readiness probe refuses to start. Verify `pnpm health` and the gate afterward.
- **Backfill.** `pnpm backfill [--chain=<id>] [--limit=<rows>] [--rate=<rows/s>]`
  walks one chain at a time (default: every configured chain) with a resumable
  cursor. `--limit` is a soft cap at Graph-page granularity (minimum 1000): a
  run commits the page it starts before stopping, so it can overshoot by up to
  one page. The cursor stores the page's last Graph id, so the next run resumes
  inside the timestamp group instead of at its head. A crash mid-page replays
  one idempotent page. A `--limit` run or a crash leaves
  `backfill_cursor.finished` false, so it cannot open the gate.
- **Gate.** `backfill_done` opens only after a walk reaches its end and no
  retryable `dirty(treasury)` row remains. Rows parked at the 5-attempt cap are
  excluded on purpose; the lanes never take them again, so they must not pin
  the site to live. The daily reconcile or manual cleanup clears them.
- **Rebuild derived tables.** Stop the worker, then truncate
  `verse_metrics`/`verse_totals`/`verse_volume_hour`, clear
  `hour_bucket_state` and `rollup_apr_state`, delete the whole per-chain
  `sync_state` rows (both `backfill_cursor` and `backfill_done`), and delete the
  `reconcile-start` and `reconcile-lane` rows from `service_heartbeat` to
  release the daily gate and its rotation cursors. Clearing only the cursor is
  not enough: the gate only opens, so the site would keep reading a
  half-reloaded table. Then run a complete `pnpm backfill` and one
  worker/reconcile cycle. The backfill writes identity/structural rows, the
  `verse_totals` identity/size row, and treasury balances (a failure queues
  `dirty(treasury)`), and queues `dirty(price)` for every row it writes; the
  price, omni, volume, and APR columns are filled by the lanes and the daily
  reconcile.
- **Shutdown.** SIGINT/SIGTERM abort the lanes and let the round reach a
  checkpoint; `SHUTDOWN_GRACE_MS` (30 s) is the hard exit. A lane does not
  stack ticks: a tick that arrives while the previous round runs is counted as
  skipped, not queued.
- **Seed.** `pnpm seed --synthetic=<rows>` writes rows indistinguishable from
  real data. It refuses non-local databases by default; on a shared database
  require `--allow-remote` or `SEED_ALLOW_REMOTE=1`.

## 11. Verification

`pnpm check` is the inner gate: `pnpm typecheck` (`tsc --noEmit`), `pnpm lint`
(`biome check .`), `pnpm invariants`, then `pnpm test` (`vitest run`).
`pnpm verify` is the delivery gate: the same checks plus `pnpm coverage`, and
CI runs it. `pnpm invariants` scans source-level red lines: money/verse_id
conversions, the `migrations/.manifest.json` SHA-256 manifest, lane value
imports, and the `../OutrunDapp` chain/address cross-check when the sibling
checkout exists. The frontend vendors the contract fixtures under
`contracts/outrun-backend/` and its unit tests read them; the same invariants
check compares the vendored copies. New migrations are registered with
`pnpm invariants:update`;
changing an applied migration's hash fails the gate. `pnpm coverage` runs
`vitest run --coverage` (v8, text-summary/json-summary/html). CI
(`.github/workflows/ci.yml`) provisions
Postgres 16, sets `DATABASE_URL_TEST` to a TCP URL, runs `pnpm audit:deps`
(production advisories vs `docs/security/accepted-advisories.json`), then
`pnpm verify`, and uploads the coverage report; a `docker` job builds the image
and renders the compose configuration. Repository-level secret detection uses
GitHub Secret Scanning with Push Protection. A lefthook
pre-commit hook runs `biome check --write` on staged `.ts`/`.js`/`.json` files
(`pnpm hooks` installs it).

Database suites use `DATABASE_URL_TEST`; `tests/setup.ts` defaults it to the
unix-socket URL `postgres:///outrun_test?host=/var/run/postgresql` when unset,
so they run by default. An explicitly empty value skips them.
`vitest.config.ts` fixes `fileParallelism: false`
because the suites share one test database and `migrations.test` drops the
schema mid-file; do not parallelize test files. Tests are laid out under
`tests/` by domain (`tests/price/`, `tests/structure/`, `tests/worker/`,
`tests/reconcile/`, `tests/treasury/`, `tests/rollup/`, `tests/properties/`,
`tests/contracts/`) with cross-cutting suites at the top level
(`tests/derive.test.ts`, `tests/recompute.test.ts`, `tests/migrations.test.ts`,
`tests/docs.test.ts`, and others).

Benchmarks and their interpretation live in `bench/README.md`:
`bench-price-lane`, `bench-mixed`, `bench-buckets`, `bench-pool`,
`bench-apr`, plus the rate matrix runner. Production-only measurements are
tracked in `docs/validation-plan.md`.

## 12. Airdrop API

`src/airdrop-api.ts` is a separate loopback Airdrop API process (`127.0.0.1:4177`,
bearer token from `AIRDROP_API_TOKEN`, no browser CORS) serving `/v1/airdrop/*`.
Its tables (`airdrop_snapshot`, `airdrop_evm_allocation`,
`airdrop_solana_allocation`, `airdrop_chain_lock`, `airdrop_chain_lease`,
`airdrop_intent`, `airdrop_authorization`, `airdrop_record`, `solana_binding`,
`voucher_record`, `airdrop_sync_state`, `airdrop_finalized_checkpoint`, and
`airdrop_reorg_audit`) live in the baseline migration `001_init.sql`. The
baseline includes the nullable Solana `voucher_id` unique key, binding proof
columns, active snapshot and allocation immutability, authorization reuse
indexes, verified finalized checkpoints, Claim/Voucher block provenance,
explicit `orphaned_at` state, and the append-only reorg audit log. Claim tables
never share the metrics write locks. The process backfills missing `voucher_id`
values before listening and refuses to start while any row remains NULL.

Production keeps the Airdrop API bound to loopback. A co-located `cloudflared`
process exposes only `/v1/airdrop/*` through Cloudflare Tunnel, and Cloudflare
Access requires the Vercel server's service token before traffic reaches the
local listener. The Vercel function also sends `Authorization: Bearer
<AIRDROP_API_TOKEN>` and forwards the resolved client IP in `x-forwarded-for`.
The Signer Service remains private and is never exposed through the Tunnel.
The browser never receives the Airdrop API URL, service token, or bearer token.

- Testnet runtime exposes only the enabled Season 1 claim chains `11155111`
  (`ethereum`) and `84532` (`base`), with `VoucherPool(1)` only on `11155111`.
  Mainnet chain definitions are parseable for tests but the runtime refuses
  `AIRDROP_ENVIRONMENT=mainnet`. A chain has independent `enabled` (user-facing
  selection and new signing: `/config` `claimChains`, `merkle_authorize`,
  `voucher_authorize`) and `tracked` (permanent campaign participation:
  account claimed reads, reconciliation, `reportMerkleClaim`,
  `reportVoucherClaim`, Solana voucher reads/binding). A disabled but tracked
  voucher chain remains queryable and reconciled. `AIRDROP_ETHEREUM_ENABLED` and
  `AIRDROP_BASE_ENABLED` toggle the default testnet chains; `AIRDROP_CHAINS_JSON`
  is mutually exclusive with the dedicated chain env keys and rejects mixed
  configuration. The default testnet chains (shared by Airdrop API, Signer
  Service, and airdrop-reconcile through `loadAirdropPolicyConfig`) read
  `AIRDROP_CAMPAIGN_CAP_WEI` (default `160000000000000000000`),
  `AIRDROP_SOLANA_POOL_CAP_WEI` (default `25000000000000000000`),
  `AIRDROP_SOLANA_MAX_CLAIM_WEI` (default `300000000000000000000`),
  `AIRDROP_POOL_ID` (default `1`), `AIRDROP_START_TIME` (default `0`), and
  `AIRDROP_END_TIME` (default `0`). Airdrop API `validateStartup` compares the
  campaign/pool parameters against on-chain campaign/VoucherPool values and
  reports `CONFIG_MISMATCH`; such issues are logged and keep signing
  fail-closed. Per-chain validation, `getConfig`, account preflight, and Signer
  Service campaign/pool reads batch their `eth_call`s through the canonical
  Multicall3 deployment at
  `0xcA11bde05977b3631167028862bE2a173976CA11`; `eth_getCode` and block probes
  remain separate RPC methods. A failed Multicall3 leg is reported as
  `RPC_UNAVAILABLE`, and cached startup failures are never reused. Signer
  Service compares them when a signing request arrives
  (`validateSignerRequest`), reads tracked `claimed` state concurrently, and
  rejects the request with `CONFIG_MISMATCH` or `ALREADY_CLAIMED` as
  appropriate.
  `airdrop-reconcile` loads the same shared configuration without comparing
  campaign/pool parameters against chain state.
  Offline `activate` falls back to `AIRDROP_APPROVED_BY` and
  `AIRDROP_APPROVAL_REF` when the flags are omitted, and offline `import`,
  `seed-fixture`, and `activate` accept only the `testnet` environment.
- Every tracked chain requires an explicit `startBlock`; configuration without
  it fails to load. Reconciliation scans `eth_getLogs` in adaptive chunks
  starting at `AIRDROP_LOG_BLOCK_RANGE` (default 2000 blocks, minimum 100), halves
  the span on range-limit errors, treats pruned-history errors as
  `CONFIG_MISMATCH`, and advances the persisted cursor only after a chunk's
  events are recorded. The finalized head is the lower of the chain's
  `finalized` block tag and `latest - AIRDROP_FINALITY_CONFIRMATIONS` (floored at
  zero), so the confirmation setting can add safety depth but cannot advance
  past chain finality. `reportMerkleClaim` and `reportVoucherClaim` verify that
  the receipt `blockHash` matches the canonical finalized chain block hash
  before writing irreversible records; receipts above the finalized head return
  `TX_PENDING` with HTTP 202. Report preconditions use one CTE query and the
  receipt/finality reads run concurrently. Reconciliation persists `finalized_block_hash`
  alongside `finalized_block` and verifies stored cursor hash continuity on
  every round, failing closed with `CONFIG_MISMATCH` without advancing the
  cursor if a mismatch occurs. Reconcile also verifies each fetched log's block
  hash against the canonical chain, rejects logs outside the requested block
  range, batch-loads allocation lookups per chunk, deduplicates block-hash
  reads, and re-checks the previous chunk hash before advancing. A stored cursor
  with a NULL hash fails closed and must be reset to replay from `startBlock`.
- Snapshot imports validate the `claim_manifest.json` file hashes, rebuild the
  EVM Merkle root from double-hash leaves, verify every proof, validate Solana
  addresses/base58 and totals, and reject `simulation=true` or missing/mismatched
  `review.json` in the production path. The testnet fixture uses the separate
  `seed-fixture` path, which refuses non-local databases unless
  `--allow-remote` or `AIRDROP_FIXTURE_ALLOW_REMOTE=1` is set and optionally pins
  `AIRDROP_FIXTURE_MANIFEST_SHA256`. Importing a different snapshot directory
  replaces an inactive snapshot row in place only while all claim state tables
  are empty; an active snapshot or same-directory content change conflicts.
  Re-activating an active snapshot is idempotent and never overwrites its
  approval fields. Database triggers reject updates/deletes on active snapshots
  and inserts/updates/deletes on their allocation rows; only the one-time
  `voucher_id` backfill on a legacy NULL row is permitted.
- `merkle_authorize` uses a two-phase chain lease (`airdrop_chain_lease`) before
  calling the signer so permanent `airdrop_chain_lock` is never written before a
  valid signature is issued. Definitive signer rejections release the lease
  immediately so the user can select another chain; uncertain transport
  timeouts retain the lease until `deadline` (at most 15 minutes) to prevent
  cross-chain double-signing. On signing success, `airdrop_chain_lock`,
  `airdrop_authorization`, and `airdrop_intent.response_json` commit atomically in
  one transaction and clear the lease. Lease acquisition is a conditional
  upsert: an active lease is never overwritten, even by the same chain and
  nonce, so concurrent requests cannot both obtain signatures. Authorization requests
  never hold a database transaction across chain RPC reads; they perform
  preflight reads and RPC validation first, then use a short transaction for
  lease and intent writes. Activation is idempotent for an active snapshot and
  refuses while any lock, active lease, binding, intent, authorization, or
  claim record exists. Before issuing a fresh signature, Merkle and Voucher
  authorization return the newest still-valid authorization for the same
  snapshot, account, chain and voucher when at least 120 seconds remain. The
  cached response is validated against the expected signer and current
  allocation before reuse, bounding KMS issuance to at most one authorization
  per account/chain or voucher during each roughly 13-minute reuse window.
- Public `GET /v1/airdrop/accounts/:evm` and `GET /v1/airdrop/solana/:solana`
  return only public eligibility/allocation and claim state. They never return
  `bound`, binding addresses, vouchers, or voucher/address mappings. All Solana
  binding relationships and bound voucher details require wallet-signed private
  queries:
  `POST /v1/airdrop/accounts/vouchers` (EIP-712 `AirdropAccountLookup`, max
  10-minute deadline) and `POST /v1/airdrop/solana/lookup` (Phantom Ed25519
  `OutrunAirdropLookup`, max 10-minute deadline). The lookup nonce is consumed
  atomically with the subject rate-limit buckets for the remaining deadline
  window, so a signed lookup cannot be replayed. `GET /accounts` loads the
  active snapshot, EVM allocation, chain lock, and active claim record in one
  CTE query, reads tracked `claimed` state concurrently, reuses per-chain
  campaign/paused reads for the startup-cache window, and shares one in-flight
  lookup for concurrent requests of the same address.
- Airdrop API and Signer Service use separate configuration and trust boundaries.
  `loadAirdropConfig` requires the Airdrop API credentials, validates rate-limit
  settings, and requires `AIRDROP_SIGNER_PROVIDER=signer-service` in production.
  `loadSignerServicePolicyConfig` loads signing policy without
  `AIRDROP_API_TOKEN`, rejects the recursive `signer-service` provider, and
  requires `AIRDROP_SIGNER_PROVIDER=aws-kms` in production. `pnpm airdrop-api` loads
  only `.env` and `.env.local`; `pnpm signer-service` loads only
  `.env.signer` and `.env.signer.local`.
- The API sends structured Merkle or Voucher requests to the private Signer
  Service (`/v1/identities`, `/v1/sign`) through `createRemoteClaimSigner`.
  Remote callers cannot submit an arbitrary digest. Signer Service authenticates
  the caller via native TLS 1.3 mTLS (`SIGNER_SERVICE_TLS_*`, optional client
  certificate CN allowlist in non-production, required in production) plus
  Bearer token.
  The `*_ALLOW_HTTP_SIDECAR` switches are local-test-only, loopback-restricted,
  and rejected in production. Plaintext HTTP is only accepted on loopback;
  non-loopback Signer Service and Airdrop API signer URLs must use HTTPS, and
  production Airdrop API must bind loopback behind local `cloudflared` with
  Cloudflare Tunnel + Access and no public inbound port. The
  service also verifies the domain, environment,
  deadline, and user EIP-712
  signature, then independently re-reads the active snapshot, eligibility,
  permanent chain lock or matching unexpired `airdrop_chain_lease`, Solana
  binding, existing claim/voucher record, on-chain campaign or VoucherPool
  configuration, pause state, time window, caps, `claimed`, and `usedVoucher`
  before signing. Voucher signing recomputes and verifies the stored EVM and
  Ed25519 binding proof, so a forged or modified `solana_binding` row is
  rejected even if the Airdrop API database write path is compromised.
  `scripts/signer-readonly-role.sql` defines the least-privilege read-only
  PostgreSQL role limited to `SELECT` on the 8 claim tables and creates it
  NOLOGIN until an operator sets a secret-manager password. Request
  correlation propagates `x-request-id` end to end from Airdrop API to Signer
  Service, and structured audit logs record `requestId`, `action`, `actor`,
  `chainId`, `txHash`, `rateLimitResult`, `clientIp`/`clientCn`, `status`, and
  `errorCode` without logging request bodies, tokens, private keys, or
  signatures.
- The active signer is a local viem key only for non-production testnet. In
  production Signer Service uses two distinct `ECC_SECG_P256K1` AWS KMS keys
  (`AIRDROP_EVM_KMS_KEY_ARN` and `AIRDROP_VOUCHER_KMS_KEY_ARN`) through an injected
  client. The two signer addresses must be distinct and match
  `AIRDROP_SIGNER_EVM_ADDRESS` and `AIRDROP_SIGNER_VOUCHER_ADDRESS` when configured.
  Read endpoints start and answer with degraded `status`/`reasonCode` values
  when a signer, RPC, or config prerequisite is unavailable; all signing
  endpoints fail closed with `503` (`SIGNER_UNAVAILABLE`, `RPC_UNAVAILABLE`, or
  `CONFIG_MISMATCH`) until startup validation succeeds.
- `GET` routes consume `global:read`; `POST` routes (signing, private lookups,
  and report submissions) consume the separate `global:write` bucket, so public
  read traffic cannot starve signing.
  Unauthenticated requests are bounded before the token check by an in-memory
  pre-authentication bucket (`120` global and `30` per client address per
  window), and repeated pre-authentication rejections suppress request info
  logs.
  Subject buckets are charged atomically only after signature verification
  (invalid requests, signatures, expired intents, unavailable signers, and
  unsupported targets do not consume a victim's bucket), with no preflight
  oracle for unverified accounts. Unsigned `report*Claim` routes do not charge
  victim account buckets; they reserve an atomic per-`(chainId, account,
  txHash)` cooldown (`AIRDROP_RATE_REPORT_COOLDOWN_MS`, default 10 seconds) before
  any receipt RPC work, so concurrent retries and ignored `targetChainId`
  fields cannot bypass it. `GET /accounts` and `GET /solana`
  do not key buckets by arbitrary addresses and support an optional short-TTL
  read cache (`AIRDROP_ACCOUNT_CACHE_MS`) invalidated on writes; `getConfig` uses
  the `AIRDROP_STARTUP_CACHE_MS` success cache (default 30 seconds), while failed
  startup validation is not cached. All routes
  support either in-memory or shared Upstash Redis REST rate limiting
  (`UPSTASH_REDIS_REST_URL` / `UPSTASH_REDIS_REST_TOKEN`),
  failing closed with HTTP `503` on write/sign/private-query routes when Redis
  is unavailable. Authenticated handlers are bounded by `AIRDROP_MAX_IN_FLIGHT`
  (default `16`); requests above the bound fail fast with `429` instead of
  waiting behind the connection pool. Production Redis REST and chain RPC URLs
  must use HTTPS.
- Reconciliation is a separate process, not part of the Airdrop API server.
  `pnpm airdrop-reconcile` scans `MerkleClaimed` and `VoucherClaimed` on all
  tracked chains from the persisted cursor/finalized cursor and writes
  `airdrop_record`/`voucher_record` only from verified chain events and readbacks.
  Each applied chunk records a finalized checkpoint. If a stored cursor or an
  active record above the cursor no longer matches the canonical block hash,
  reconciliation finds the newest verified checkpoint, rewinds the cursor,
  marks later claim and voucher rows as `orphaned_at` with an audit entry, and
  replays from the next canonical block. An orphaned row is reinstated only if
  the replacement chain contains a valid event for the same account or voucher.
  Its PostgreSQL role needs `SELECT`, `INSERT`, and `UPDATE` on the claim and
  voucher tables plus `INSERT` on `airdrop_reorg_audit`. The audit table is
  append-only and neither internal table is granted to the Signer Service.
  It uses policy configuration without Airdrop API credentials or signer access,
  holds a PostgreSQL advisory lock so replicas cannot overlap, and supports
  `--once` or `AIRDROP_RECONCILE_INTERVAL_MS` (default 60 seconds; `0` runs one
  round and exits). Voucher records do not depend on a stored Solana binding.
  Before issuing a signature, Airdrop API and Signer Service read the current
  on-chain `claimed` and `usedVoucher` state, so background scan lag cannot
  authorize a duplicate claim. Reconcile failures log redacted metadata and
  distinguish RPC failures from database errors. Airdrop API shutdown drains
  in-flight HTTP requests up to `AIRDROP_SHUTDOWN_GRACE_MS` before forcing sockets
  closed, then ends its pool. Signer Service shutdown drains in-flight HTTP
  requests for up to 20 seconds before forcing sockets closed, then ends its
  pool and exits non-zero if the pool fails to close.

`pnpm airdrop-api` runs the server; `pnpm signer-service` runs the independent
signer; and `pnpm airdrop-reconcile` runs reconciliation. `pnpm airdrop-api import
<global-dir>`, `pnpm airdrop-api seed-fixture <global-dir>`, and `pnpm airdrop-api
activate <snapshot-id> --approved-by ... --approval-ref ...` handle offline
lifecycle operations.

## 13. Account API (`/v1/referral/*`) & R2 Disaster Recovery

`src/account-api.ts` is the loopback Account HTTP service (`127.0.0.1:4178`,
Bearer token from `ACCOUNT_API_TOKEN`, no browser CORS) serving
`/v1/account/health`, `/v1/referral/*`, and (when `TELEGRAM_NOTIFY_BOT_USERNAME`
is configured) `/v1/notify/*` for Dapp server-side proxy routes behind
Cloudflare Tunnel + Access (wire contract `contracts/account-api.json`). Its
table `referral_codes` lives in baseline migration `001_init.sql` and never
shares metrics worker locks.

- **Code grammar**: 8-character Crockford Base32 (`^[0-9A-HJKMNP-TV-Z]{8}$`, 40
  bits from `crypto.randomBytes(5)`, zero modulo bias), disjoint from 42-char
  `0x` EVM addresses. One permanent code per non-zero EVM address.
- **Creation & proof**: `POST /v1/referral/codes` requires a valid EIP-712
  `CreateReferralCode` signature (`domain: { name: 'OutrunReferral', version: '1', chainId }`,
  `action: 'CREATE_REFERRAL_CODE'`, `appDomain === ACCOUNT_APP_DOMAIN`,
  `now <= deadline <= now + 600`, `chainId` in `ACCOUNT_ALLOWED_CHAIN_IDS`).
  Full proof columns (`app_domain`, `chain_id`, `nonce`, `deadline`, `signature`,
  `sig_version`) are persisted alongside `(code, address)` for offline
  self-verification. Writes use `INSERT ... ON CONFLICT (address) DO NOTHING`
  with primary-key collision retry (idempotent on double-submit and concurrent
  requests) and fail-closed Upstash Redis rate limiting (`503` when Redis is
  configured and unreachable).
- **Read routes**: `GET /v1/referral/codes/:code` uses a positive-only LRU cache
  (default 10,000 entries, 1h TTL; 404 is never cached) and returns EIP-55
  checksummed `address`. `GET /v1/referral/accounts/:address` returns
  `{ code: string | null, address, createdAt: string | null }`.
- **Off-site R2 DR**: `pnpm referral:backup` snapshots `referral_codes` inside a
  `REPEATABLE READ READ ONLY` transaction, writes deterministic gzipped JSONL
  and `.manifest.json` to a dedicated private R2 bucket (minimal Node `crypto` +
  `fetch` AWS SigV4 client), verifies both objects via `HEAD`, blocks updates if
  `rowCount` shrinks relative to `latest.json` (anti-shrink guard unless
  `--allow-shrink`), updates `latest.json`, prunes snapshots older than
  `REFERRAL_BACKUP_RETENTION_DAYS` while preserving at least 7 snapshots, and
  optionally pings `REFERRAL_BACKUP_HEALTHCHECK_URL`. `pnpm referral:restore`
  validates SHA-256 hashes, row count, uniqueness, and re-verifies every row's
  EIP-712 signature before atomic single-transaction restore (`--apply`).

## 14. Read-only Metrics API

`src/metrics-api.ts` is a separate loopback HTTP service (`127.0.0.1:4181`,
Bearer token from `METRICS_API_TOKEN`, no browser CORS) serving `/v1/metrics/*`
to the Dapp server through Cloudflare Tunnel + Access. It connects with
`METRICS_API_DATABASE_URL` (`outrun_ro`, default read-only transactions) and
never loads the worker read-write `DATABASE_URL` or `RECOMPUTE_TOKEN`. The wire
contract is `contracts/metrics-api.json` and `tests/contracts/`.

- **Routes**: `GET /v1/metrics/health` (`SELECT 1`); `POST /v1/metrics/ranked`
  (fixed query schema: chain, stage, mode, 10 sort keys, order, limit 1–100,
  overfetch 0–16, optional `position.seg` boundary); `GET /v1/metrics/totals`
  (`count(DISTINCT verse_id)` over locked/unlocked stages). Error envelope codes:
  `UNAUTHORIZED`, `INVALID_REQUEST`, `NOT_FOUND`, `METHOD_NOT_ALLOWED`,
  `PAYLOAD_TOO_LARGE`, `UNSUPPORTED_MEDIA_TYPE`, `NOT_READY`, `UNAVAILABLE`,
  `TIMEOUT`, `BUSY`, `INTERNAL_ERROR`.
- **Gate**: every configured chain has `sync_state.backfill_done = true` and the
  `worker` heartbeat is within `METRICS_STALE_MS` with a null note or a JSON
  object `ok !== false`; otherwise `503 NOT_READY`.
- **Ranking**: the SQL shapes, existence probes, empty-page default-order
  fallback, and cross-asset three-leg merge match the Dapp direct-Postgres
  fallback. Rows are returned raw (numeric strings, ISO timestamps, NULL);
  `prices` are 8-decimal strings (`UUSD` par, `UETH` from the 11155111 feed,
  `UBNB` null) from the same read used in SQL, and `rankedAssets` lists the
  cross-asset legs that competed. An unpriced asset with rows in the partition
  returns `outcome: "fallback"` so the caller degrades to live. Dapp adds Graph
  cards, hydrates display values, and computes/signs cursors.
- **Budgets**: Dapp client timeout 10 s > API request deadline 8 s; each SQL
  statement runs with `SET LOCAL statement_timeout = min(5000, remaining)` in a
  read-only transaction; write-after-write visibility across the probe cache is
  bounded by `METRICS_PROBE_TTL_MS` (30 s). The read-only pool defaults to
  `max: 6`, connection timeout 3 s, `max_in_flight: 12`, and the health route
  bypasses the in-flight cap.
- **Prices**: the ranking price reader caches success for
  `METRICS_PRICE_TTL_MS` with stale-while-revalidate, retains the last valid
  round for `METRICS_PRICE_RETENTION_MS` during RPC failures, negatively caches
  failures for `METRICS_PRICE_FAILURE_TTL_MS`, and uses one 3000 ms attempt per
  RPC endpoint (`METRICS_PRICE_RPC_URL` overrides the chain list; comma-separated
  URLs fail over in order).

## 15. Telegram Notify Routes & Worker

Notification binding/status/unbinding routes (`/v1/notify/*`) are served by
`src/account-api.ts` (`127.0.0.1:4178`, Bearer token `ACCOUNT_API_TOKEN`, no
browser CORS) whenever `TELEGRAM_NOTIFY_BOT_USERNAME` is configured; when unset,
`/v1/notify/*` fails closed with `503 SERVICE_UNAVAILABLE`. `src/notify-worker.ts`
is a single-instance outbound-only worker (advisory lock `742119025`, exit `78`
when busy, heartbeat row `service_heartbeat.id = 'notify-worker'`) that runs
Telegram Bot `getUpdates` long polling, three key-event on-chain scanners, and a
priority delivery dispatcher. Zero new npm dependencies are added (Node native
`fetch` + `node:crypto` + existing `viem`/`pg`/`zod`). Its five tables live in
baseline migration `001_init.sql`.

- **Ownership proof & replay guard**: `POST /v1/notify/bind-tokens` and
  `POST /v1/notify/unbind` require EIP-712 signatures (`domain: { name: 'OutrunNotify', version: '1', chainId }`,
  `BindTelegramNotify` / `UnbindTelegramNotify`, `now <= deadline <= now + 600`,
  `appDomain === ACCOUNT_APP_DOMAIN`, `chainId` in `ACCOUNT_ALLOWED_CHAIN_IDS`).
  Both routes atomically record `nonce` in `tg_consumed_nonces` so neither bind
  nor unbind signatures can be replayed within their deadline window.
- **Deep-link token & chat isolation**: Bind tokens are 24 random bytes encoded
  as unpadded base64url (32 chars, strictly `^[A-Za-z0-9_-]{32}$`, under
  Telegram's 64-char `/start` payload limit). Only `SHA-256(token)` is persisted
  in `tg_bind_tokens` (5 min TTL, single-use atomic consume). `/start <token>`
  accepts `chat.type === 'private'` only, enforces `1 EVM address -> 1 chat_id`
  (atomic overwrite on re-bind) and `1 chat_id -> max 5 EVM addresses`.
- **Privacy & PII scrub**: `GET /v1/notify/accounts/:address` returns only
  `{ bound: boolean }` (never `chat_id`, username, or `boundAt`). Unbind,
  `/stop`, and Telegram HTTP `403` hard-delete `tg_subscriptions` and immediately
  scrub pending deliveries for the removed address/chat. Terminal rows in
  `tg_notify_deliveries` (`sent` / `dropped`) immediately NULL `chat_id`,
  `message_text`, and `addresses`, keeping only `dedupe_key` for idempotency.
  Bot tokens, raw `chat_id`, tokens, and signatures are never logged.
- **Reverse-intersection scanners & priority dispatch**:
  - **P0 (`protection-window`, 2 min)**: Reads recent Subgraph `VerseStageChange(stage='unlocked')`
    within the 24h window + `GenesisParticipation`, intersects with
    `tg_subscriptions`, verifies live `Launcher.userGenesisData(verseId, account)`
    (`genesisFund > 0 && !isRedeemed`) via Multicall3, and enqueues `t0` and
    `t18h` notifications grouped per chat.
  - **P1 (`dao-rewards`, 15 min)**: Reads Subgraph `GovernanceCycle(status='started', cycleId > 1)`
    within `7d` / `24h` of `endTime`, pulls candidate `GovernanceVote` voters
    within `[prevStartTime - 1d, max(prevEndTime, cycleStart) + 1d]`, intersects
    with `tg_subscriptions`, and verifies live `Incentivizer.getClaimableReward(user)`
    via Multicall3.
  - **P2 (`dao-proposals`, 3 min)**: Per-DAO scoped (never global broadcast).
    Cursor-walks Subgraph `GovernanceProposal(status='created')`, pulls
    `VaultDelegation` + `VaultDelegateWeight` and reads live `vault.totalSupply()`
    (1 RPC call per proposal), applies dust-floor filtering (`NOTIFY_PROPOSAL_DUST_BPS`,
    default `1` bp) and per-DAO rolling 24h cap (`NOTIFY_PROPOSAL_DAILY_CAP`,
    default `3`), intersects with `tg_subscriptions`, and strips URLs/markdown
    from user-submitted descriptions (`link_preview_options.is_disabled = true`,
    fixed canonical official DApp URL).
  - **Dispatcher**: Drains `tg_notify_deliveries` by `priority ASC, next_attempt_at ASC, created_at ASC`,
    50 ms pacing, honors HTTP `429 retry_after`, purges blocked chats on HTTP
    `403`, and retries transient errors with exponential backoff (max 5 attempts).


## 16. Candle RPC stream (finalized history + live SSE)

### 16.1 Topology and boundaries

The candle path is two independent processes plus the shared Postgres candle
tables. It does not use The Graph. `verse_candle_1m` / `verse_candle_1h` hold
finalized history; `candle_pool`, `candle_stream_state`, and
`candle_backfill_checkpoint` hold the pool registry, finalized stream boundary,
and backfill progress.

- **`candle-worker`** (`src/candle-worker.ts` + `src/candles/`): one process
  per host or an optional standby on the same host. It holds one session-level
  Postgres advisory lease per configured chain (`candleChainLeaseKey(chainId)`).
  A process that holds no lease is a standby: it binds no port and writes no
  finalized rows or broadcasts. Losing the lease session immediately stops the
  engines, closes the History API/IPC listeners, and reconnects/retries the
  lease; re-acquiring rebuilds the chain from `overlay_start_block` and
  reconciles before serving again. Active workers bind the private History API
  on `127.0.0.1:4182` (token required, fail-fast on port conflict) and the local
  IPC Unix socket. Startup of the History API/IPC does not depend on Graph
  readiness or subgraph probes.
- **`candle-stream`** (`src/candle-stream.ts` + `src/candles/stream-server.ts`):
  binds `127.0.0.1:4183` only and exposes `GET /v1/candles/stream`. It holds
  no database URL or server-RPC credentials; it is a stateless fanout layer
  that authenticates to the worker IPC with `CANDLE_IPC_TOKEN`, validates
  connection quotas/CORS, adds per-connection `seq`, and streams events. It
  reconnects IPC and resubscribes; when no worker IPC is available it answers
  `503`, and capacity exhaustion rejects new connections instead of blocking
  the worker. The port serves no History route; the History port serves no SSE
  route.

The production RPC prerequisite is a PAYG/dedicated/self-hosted provider that
supports the required `eth_getLogs` block range for the chain's finality tail
(Alchemy Free's 10-block limit cannot serve tail reconciliation). Server RPC
URLs/keys live only in the candle-worker environment (`RPC_URL_<chainId>`,
`WS_RPC_URL_<chainId>`); browser read-only RPC and wallet providers never serve
candles. `CANDLE_LOG_RANGE_BLOCKS` and `CANDLE_MAX_POOLS_PER_FILTER` bound
requests, and `pnpm backfill:candles --dry-run` reports blocks, calls, CU and
hours before any write.

### 16.2 Registry, tail ledger, finalization and reorgs

- **Pool registry:** Hook `PoolInitialized` and
  `PoolInitializationAuthorized` events are paired by poolId (out-of-order events
  stay pending). The Launcher `getVerseIdByMemecoin` selects the memecoin side
  of the pool; only one non-zero side is a main pool, both zero or both non-zero
  is discarded. `getMemeverseByVerseId` verifies the uAsset/memecoin and ERC20
  `decimals()` are read and cached. `startPriceX96` seeds the first open price.
  Finalized pools persist in `candle_pool`; unfinalized registrations live in
  memory and roll back with the tail.
- **Fail-closed metadata barrier:** any unpaired init/auth event, unknown-pool
  swap, or failed Launcher/decimals read records a barrier block; promotion
  never advances past that block and the unknown-swap buffer has a hard cap that
  pauses acceptance rather than evicting logs. Persistent errors retry on later
  reconciles and keep health degraded.
- **Swap keys and logs:** `Swap` logs come from the shared PoolManager filtered
  by registered main-pool `poolId` topics (sharded to the provider topic cap);
  HTTP `eth_getLogs` is the reconciliation/backfill source and WS
  `eth_subscribe('logs')` is the low-latency source. Every swap is keyed by
  `(chainId, blockNumber, blockHash, logIndex)`, ordered by `logIndex` inside a
  block, deduped idempotently, and its block timestamp is read from the
  canonical block header whose hash must equal the log's `blockHash`.
- **Tail ledger:** per chain in memory from `overlay_start_block` to the head:
  canonical block headers/hashes, ordered swaps, and 1m buckets aggregated with
  the existing `sqrtPriceX96`/uAsset-leg math and prior-close continuity
  (seeded from finalized history; `startPriceX96` only for a brand-new pool).
  Periodic reconcile (and every WS reconnect) fetches the canonical range from
  `overlay_start_block`, detects hash/log divergence, rolls back to the common
  ancestor, rebuilds the tail, and bumps `revision`; it never rewrites finalized
  history. A mismatch at or below a recorded finalized block is rejected as a
  provider inconsistency.
- **Finalization:** on each poll the finalized head is resolved (reliable
  `finalized` tag or configured confirmation depth; unreliable tags fall back
  conservatively and are reported). Promotion requires canonical coverage
  through the finalized target and no metadata barrier before it; when the tail
  exceeds `maxTailBlocks`, each promotion advances a bounded chunk around
  `maxTailBlocks` (never the full tail; at most one minute beyond the cap to
  cross a minute boundary) and health stays degraded until it catches up. Only 1m
  buckets whose end time is `<= finalized timestamp`
  are promoted; `verse_candle_1h` receives only complete finalized hours
  derived from 1m, never a partial hour. Promotion is one transaction: upsert
  finalized pools/1m, roll complete hours, update `candle_stream_state`
  (`finalized_block_number/hash/timestamp`, `promoted_through_ts`,
  `overlay_start_block/hash`, `registry_through_block/hash`), and prune 1m rows
  older than 30 days. Only after commit are promoted swaps removed from memory;
  the new overlay boundary is the first canonical block with timestamp `>=`
  `promoted_through_ts`. Reads dedupe by bucket start with finalized rows
  winning over the tail.

### 16.3 History API (private, 4182)

`GET /v1/candles/history?chainId=&verseId=&tf=&before=&limit=&includeProvisional=0|1`
on `127.0.0.1:4182`, requiring `Authorization: Bearer <CANDLE_API_TOKEN>`
(constant-time compare; empty/short tokens fail startup/config). Query
parameters are strict: chainId in config, verseId decimal uint256, tf in
`1m/5m/15m/1h/4h/1d/1w`, `before` floor-aligned to the tf step, `limit`
normalized to the canonical ladder (max 500), `includeProvisional` 0/1; unknown
or duplicate queries are rejected. Per-IP/global rate limits, in-flight cap,
and query timeout apply; errors are generic JSON with no RPC/stack details.

- Default `includeProvisional=0` returns only finalized, fully closed buckets:
  1m/5m/15m from `verse_candle_1m` (30-day retention window; older requests
  return `hasMore=false`), and 1h/4h/1d/1w from complete finalized
  `verse_candle_1h` rows (permanent). Only buckets containing swaps exist.
- `includeProvisional=1` overlays the finalized 1m base and the in-memory tail
  to synthesize completed-but-not-yet-finalized buckets and the current open
  bucket; buckets that are not fully finalized are marked `provisional`.
- Response: `candles[{ t, o, h, l, c, v }]` ascending, where `v` is the
  uAsset volume as an exact decimal string in display units; `hasMore`,
  `indexedThroughTs`, `finalizedThroughTs`, `provisional`, `cacheable`.
  Cacheable finalized-only non-empty pages omit the volatile `head`/`revision`
  and may be publicly cached (`s-maxage=60, stale-while-revalidate=120`);
  provisional, empty, error, and auth responses are `no-store` and include
  `head`/`revision` as applicable. All SQL is parameterized read-only.

### 16.4 Public SSE (4183)

`GET /v1/candles/stream?chainId=&verseId=&tf=` on `127.0.0.1:4183` with the
same strict parameter validation plus pool existence (checked by the worker
against the registered `candle_pool`/tail registry; unknown verse returns
`404`). CORS allows only exact origins listed in
`CANDLE_STREAM_ALLOWED_ORIGINS` (no `*`, no cookies/credentials); every
response carries `Vary: Origin` and matching requests only receive
`Access-Control-Allow-Origin`. Client identity ignores
`CF-Connecting-IP`/`X-Forwarded-For` unless the corresponding trust switch is
explicitly enabled. Quotas cover global, per-IP, per-prefix, per-ASN, per-topic
connections, per-IP connect rate, connection TTL, and a per-connection write
buffer; a slow client is disconnected, and per-topic overflow evicts the oldest
connection rather than blocking the worker.

Headers: `Content-Type: text/event-stream; charset=utf-8`,
`Cache-Control: no-cache, no-transform`, `X-Accel-Buffering: no`,
`Vary: Origin`. Protocol `v:1`: the first bytes send a randomized
`retry: <5000..30000>`, then `event: snapshot` with
`{ v, chainId, verseId, tf, revision, seq, head, finalizedThroughTs, tailFromTs, truncated, candles }`
carrying the unfinalized tail snapshot (capped by
`CANDLE_STREAM_MAX_SNAPSHOT_CANDLES`, oldest dropped and `truncated=true`).
`event: bar` carries one whole candle for the latest/current bucket
(`{ v, chainId, verseId, tf, revision, seq, candle }`); `event: reset`
replaces the tail with a fresh snapshot whenever previously sent buckets change
(reorg, tail rebuild, delayed-log repair, or promotion). `seq` increments per
connection event; `revision` changes whenever the chain tail is rebuilt/reset
or the worker restarts. Every `CANDLE_STREAM_HEARTBEAT_MS` the stream writes
`: hb` plus `event: ping` with `{ seq, at }`. No empty bucket is ever emitted.

### 16.5 Backfill and cutover

- `pnpm backfill:candles [--chain=<id>] [--from=<block>] [--to=<block>] [--dry-run] [--confirm-budget]`:
  takes the per-chain candle lease (mutually exclusive with live workers and
  cutover), scans the registry from `candleStartBlock`, and processes the
  finalized range in hour-aligned block windows. Each window fetches logs with
  adaptive range/topic sharding, writes closed minutes within the 30-day
  retention window (`>= cutoff` only; older swaps are aggregated directly into
  complete 1h rows), and commits its rows plus `candle_backfill_checkpoint`
  atomically before the next window. An interruption resumes by rewinding to
  the first block of the checkpoint's hour so that hour is rescanned and
  rolled up completely; existing `candle_pool` rows are reloaded so resumed
  runs keep the full pool set. `--dry-run` prints the budget model (blocks,
  `eth_getLogs` calls, header calls, estimated CU/hours) and exits;
  non-dry-run requires `--confirm-budget` or
  `CANDLE_BACKFILL_CONFIRM_BUDGET=1`. The tool never scans from genesis when
  `candleStartBlock` is missing and is never run automatically at startup.
- `pnpm cutover:candles [--chain=<id>] [--cutover-block=<n>] [--dry-run]`:
  holds all selected chain leases, resolves the finalized cutover block (or
  verifies the explicit block is at/below it), scans the registry through
  cutover, recomputes the trailing three-hour hour-aligned window ending at the
  cutover block from RPC, deletes unfinalized 1m rows and incomplete 1h rows in
  one transaction, verifies no row crosses `promoted_through_ts`, and
  initializes `candle_stream_state` (`promoted_through_ts`,
  `overlay_start_block/hash`, `finalized_block_*`, `registry_through_*`) for
  `candle-worker`. Cutover is one-way: recover before the first worker write by
  restoring the pre-cutover backup; after writes, fix-forward or restore it.

### 16.6 Health and operations

`pnpm health` reports `candle` `{ ready, reason, checkedAt, ageSeconds, stale,
chains, stream }` separately from `indexer`; each chain includes lease,
finalized/promoted/overlay/covered block, tail/maxTail/tailExceeded, barrier,
WS connected, last reconcile/finalize timestamps and errors, finalization mode
and tag reliability, and RPC request/getLogs counters. Alert on
`candle.ready === false`, a held-but-not-ready chain, a growing metadata
barrier, `tailExceeded`, or finalization stalled past the chain's expected
finality delay. Standby workers write no heartbeat. Logs never include RPC URLs
or tokens; all candle errors pass through `errorMessageOf` (http/ws/wss URL
redaction plus registered secrets).
