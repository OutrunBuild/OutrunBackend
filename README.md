# outrun-backend

Standalone backend service for Outrun verse metrics. It is a **sibling of, and fully
independent from, the OutrunDapp frontend repo** — nothing here imports from
OutrunDapp at runtime; chain facts live in `config/chains.json` so this repo is
self-contained.

Responsibilities:

- Read onchain state for every memeverse across the three testnets (RPC + subgraph).
- Recompute verse metrics into two local derived tables, rebuildable from onchain reads:
  `verse_metrics` (one row per chain — sort keys and per-chain inputs) and
  `verse_totals` (one row per verse — aggregate card values: market cap, treasury,
  omni totals, 24h volume, staking APR, size).
- Expose a recompute trigger endpoint guarded by a shared token.

## Documentation

- `docs/spec.md` — current system specification: data model, lanes, read/write
  paths, capacity and Graph cost model, operations.
- `docs/validation-plan.md` — production measurements still pending, their
  decision rules, and the benchmarks to write.
- `bench/README.md` — how to run and interpret the target-machine benchmarks.

## Runtime shape

- **Zero build**: Node 26 native type stripping runs `.ts` sources directly
  (including relative `.ts` imports). There is no `build` script and no emitted JS;
  `pnpm typecheck` (`tsc --noEmit`) is check-only.
- **No framework**: Node built-ins + `pg`, `viem`, `zod`, `pino`, `node-pg-migrate`.
  No ORM, no Redis.
- **One dependency patch** (`patches/`, wired through `pnpm-workspace.yaml`):
  `node-pg-migrate` reads its ledger in insertion order instead of `run_on`
  order. `run_on` is a wall-clock stamp, so a clock that steps backwards (an
  NTP correction on a VM) makes a later migration look older than an earlier
  one; every later `migrate` then fails its order check, and with
  `--no-check-order` a `down` picks the wrong migration. Keep the patch until
  upstream orders by id; `tests/migrations.test.ts` guards it.
- TypeScript: ESM (`"type": "module"`), strict, `erasableSyntaxOnly`.

## Local startup

```bash
# 1. Postgres 16 on host port 5433 (user/db/password: outrun)
docker compose up -d --wait

# 2. Install (pnpm 12.28, Node >=26 <27)
pnpm install

# 3. Configure
cp .env.example .env        # then fill SUBGRAPH_URL_* and RECOMPUTE_TOKEN

# 4. Migrate + run
pnpm migrate
pnpm dev                    # node --watch src/worker.ts
```

## Production Postgres

The target box (4 vCPU / 8 GB) uses the override validated by `bench/`:

```bash
docker compose -f docker-compose.yml -f compose.prod.yml up -d --wait
```

Stock `docker-compose.yml` keeps stock Postgres settings and stays the local
dev default. The production override sets `shared_buffers=2GB`,
`effective_cache_size=6GB`, `wal_compression=on`, `checkpoint_timeout=15min`,
`max_wal_size=4GB`, `max_connections=50`, and `shm_size=1gb`. Per-table
autovacuum for `verse_metrics`/`verse_totals`/`verse_volume_hour` is part of
the migrations, so `pnpm migrate` applies it on a fresh or existing database.

## Scripts

| Script          | Command                        | Purpose                                                 |
| --------------- | ------------------------------ | ------------------------------------------------------- |
| `pnpm dev`      | `node --env-file-if-exists=.env --watch src/worker.ts` | Worker with file-watch restart |
| `pnpm test`     | `vitest run`                   | Unit tests                                              |
| `pnpm typecheck`| `tsc --noEmit`                 | Type check (TS 7.0.2, no emit)                          |
| `pnpm migrate`  | `node --env-file-if-exists=.env node-pg-migrate up` | Apply SQL migrations from `migrations/` |
| `pnpm backfill` | `node --env-file-if-exists=.env src/backfill.ts` | Backfill verse_metrics + verse_totals from onchain reads |
| `pnpm health`   | `node --env-file-if-exists=.env src/health.ts` | Service health probe                                    |
| `pnpm seed`     | `node --env-file-if-exists=.env src/seed.ts --synthetic=<rows>` | Seed local database (`--synthetic` is required) |

All runtime scripts load `.env` when present via Node's
`--env-file-if-exists=.env`; no dotenv dependency is involved.

## Configuration

`src/config.ts` validates ENV once at startup via zod (`ConfigError` on failure) and
pins defaults: `priceLaneMs 600000` (10 min), `writeRate 2000` (rows/second shared by
every worker lane, treasury included; the treasury rotation budget sizes
a pass while this limiter caps the process-wide rate; the backfill CLI has its own
process-local limiter and `--rate`). The worker pool is `max=8`; the five lanes
and the loopback recompute endpoint share it, and reconcile/treasury long scans
can hold a client up to the elevated statement timeout. The recompute trigger
listens on the fixed loopback port 4176 (not configurable).

**Required ENV** (see `.env.example`):

- `DATABASE_URL` — Postgres connection string.
- `RECOMPUTE_TOKEN` — shared secret for the recompute trigger endpoint.
- `SUBGRAPH_URL_421614` / `SUBGRAPH_URL_84532` / `SUBGRAPH_URL_11155111` — subgraph
  query endpoints, **required at runtime**. `config/chains.json` intentionally keeps
  empty-string placeholders; the ENV keys override them.

## config/chains.json sources

The file mirrors the OutrunDapp testnet deployments. Keep it aligned with:

- Chain ids, names, environment: `OutrunDapp/lib/web3/chains.ts`
  (`TESTNET_CHAIN_IDS = [421614, 84532, 11155111]`).
- Public RPC defaults (first entry preferred, rest failover):
  `OutrunDapp/lib/web3/browser-rpc.ts` public endpoint table. These are
  testnet/laptop defaults; `browser-rpc.ts` forbids merging them into the Dapp's
  server config, and this sibling service is the explicit exception for testnet
  ingestion. A production deployment must replace `rpc.public` with dedicated
  server RPCs in its own `config/chains.json`. The 11155111 failover entry here
  is `sepolia.drpc.org` (the Dapp table's second entry is `1rpc.io/sepolia`).
- Contract addresses: `OutrunDapp/deployments/421614.json`, `84532.json`,
  `11155111.json` — the Memeverse-protocol set (Memeverse*, POLend, POLSplitter,
  PrincipalToken/YieldToken, OmnichainMemecoinStaker, UniswapV4PoolManager,
  UAsset.*, GenesisCredit*). OutStake-domain (`Outrun*`), faucet and mock-fixture
  contracts are excluded. 11155111 is the registration hub
  (`MemeverseRegistrationCenter`); the two spokes carry
  `MemeverseRegistrarOmnichain`.

`treasuryWhitelist` is a per-chain subset of the seven-asset universe
(UUSD/UETH/UBNB/USDC/USDT/WETH/WBNB): a chain lists only the assets that exist
there and whose address is verifiable. Each entry is
`{ symbol, address, decimals, priceFamily }` with
`priceFamily ∈ uusd | native | stable | bnb` (UUSD and stablecoins at par;
`native` = ETH-family feed for UETH/WETH; `bnb` = BNB-family feed for
UBNB/WBNB). A native/bnb asset is priced only on a chain that lists it and has
that family's feed; otherwise it stays in `treasury_assets` but makes the
verse's `treasury_usd` NULL — no partial sum is published — and is reported as
unpriced. A missing feed is never substituted with another asset's price. The
current testnet set has no BNB feed, so a verse holding UBNB has
`treasury_usd = NULL` (the card shows unavailable, not $0).

A stored symbol absent from every landed chain's whitelist is not counted; it
stays in `treasury_assets` for audit and does not make the value NULL — only a
whitelisted asset without a price does. An asset absent from a chain has no
entry — never a zero-balance placeholder. The current testnet entries are the
three uAssets only (addresses from `OutrunDapp/deployments/*.json`, 18
decimals); USDT/WBNB do not exist on this chain set and USDC/WETH addresses are
not in deployments, so they are omitted.

`decimals` is a configuration assertion: `pnpm backfill` samples every
whitelisted asset's on-chain `decimals()` once per chain and marks
`omni_complete = false` when any sample is not 18; the current UUSD/UETH/UBNB
entries are 18.

UBNB is unpriced: `UsdPriceTable.bnb` is `null` and
`src/prices/usd-snapshot.ts` has one native/ETH feed reader. A BNB feed address
in `chains.json` is not read; pricing UBNB requires adding `bnbUsdFeed` and a
second aggregator reader.

`nativeUsdFeed` is carried per chain from the deployments. The reader uses only
`NATIVE_FAMILY_CHAIN_ID = 11_155_111`; UETH is priced on Ethereum Sepolia, and
the 421614 feed address is carried but not read. A second native family requires
moving the chain id into config.

Keep this file aligned with those sources when deployments change; never import
OutrunDapp code here.

## Database

Local Postgres 16 via `docker-compose.yml` (host `5433:5432`, healthcheck on
`pg_isready`). `verse_metrics` and `verse_totals` stay derived indexes of onchain
reads — onchain RPC/subgraph remains the single source of truth; `verse_metrics`
holds one row per chain (sort keys and per-chain inputs), `verse_totals` holds one
row per verse (aggregate card values), and `verse_volume_hour` holds the local
25 h bucket window the rollup sums. `pnpm backfill` rebuilds the identity and
structural rows, writes the `verse_totals` identity/size row, and reads treasury
balances (a failed treasury read enqueues `dirty(treasury)`); the price, omni,
volume and APR columns are then filled by the worker lanes and the daily
reconcile (the backfill enqueues `dirty(price)` for every row it writes). A
complete rebuild is therefore `pnpm backfill` followed by a worker/reconcile
cycle, not the CLI alone.

## Backfill & gate

`pnpm backfill` also feeds the auto-mode gate the site reads:
`sync_state.backfill_done` stays false until two persisted facts hold —

1. the walk reached the end of its own cursor (`backfill_cursor.finished`), and
2. no retryable `dirty(treasury)` row remains for the chain.

The completion fact is stored in the cursor, so the flag is derived rather than
owned by one process: the worker re-runs the same evaluation (`src/ingest/gate.ts`)
on every treasury tick, and the gate opens without a second `pnpm backfill` once
the facts hold. A `--limit` run or a crash leaves `finished` false, so a partial
walk can never open the gate.

`--limit` is a soft cap at Graph-page granularity (minimum 1000): a run commits
the page it starts before stopping, so it can overshoot by up to one page. The
cursor stores the page's last Graph id (`backfill_cursor.lastId`), so the next
run resumes *inside* the cursor's timestamp group instead of restarting at its
head. A crash mid-page leaves the previous page's cursor and replays that page
(idempotent).

Rows parked at the retry cap (`attempts >= 5`) are excluded from the gate on
purpose: the lanes never take them again, so they must not pin the site to live
forever. `pnpm health` reports each lane's depth split at that cap; the daily
reconcile or manual cleanup is what clears them.

**Schema upgrade order**: run migrations with no lane writing: stop the worker
first. Migrations that rewrite or drop columns are not safe against a live
writer. The current subgraph must expose `totalLeveragedDebt` before the worker
starts (its readiness probe refuses an indexer that lacks the field). After
`pnpm migrate`, start the worker, run `pnpm backfill` once, and verify
`pnpm health` and the gate. Running `pnpm migrate` against a live worker is a
deployment error, not a supported hot upgrade.

**Backfill completion**: `finished` is written only by a complete backfill run.
A chain whose gate is closed stays closed until that run; the gate only opens,
never closes. The gate is per chain and the site requires **every** configured
chain to finish before it reads the derived tables.

**Rebuilding the derived tables**: truncate `verse_metrics`/`verse_totals`/
`verse_volume_hour`, clear `hour_bucket_state` (the 25h bucket cursor) and
`rollup_apr_state` (APR watermark and sweep), clear the whole `sync_state`
row (or at least both `backfill_cursor` and `backfill_done`), and delete the
`reconcile-start`/`reconcile-lane` rows from `service_heartbeat` so the first
reconcile is not gated by the previous day. Clearing only the cursor is **not**
enough once the gate is open: the gate is open-only, so the site would keep
reading the partially reloaded tables. After the reset, run `pnpm backfill` to
reopen it.

`pnpm health` also reports `lanes[]`: each lane's heartbeat age, cadence,
`stale` flag and last round error. The worker-level 30 s beat only proves the
process is alive; a lane older than 2x its cadence or carrying a `lastError`
flips `ok` to false. The worker's heartbeat note carries
`{ ok, reason, lanes }`: `ok` is false when any lane has a last error, is stuck
in a round past 2x its cadence, never completed a round past that grace, or has
not completed a round past 2x its cadence. The site reads that note and
degrades to live when it is false, so a wedged lane does not look fresh just
because the process is alive. A lane with no heartbeat row before the
`worker-start` grace is reported with `beatAt: null` and is not counted stale;
after the grace it is stale. A treasury event-feed failure (or a feed that
stops polling for 2x its cadence) is folded into the treasury lane's
`lastError`; a partial reconcile round is folded into the reconcile lane's
`lastError`. Both clear on the next clean round.

A second worker process exits with code 78 (`EX_CONFIG`, `WorkerBusyError`) when
it cannot take the advisory lock. This is a configuration/deployment error, not
a crash: run exactly one instance and stop the old process before starting the
new one (`systemctl restart`, Kubernetes `Recreate` or `maxSurge=0`). Do not
auto-restart exit 78; alert instead. Real crashes (exit 1) use the platform's
exponential backoff; a fixed long delay does not fix an overlapping deploy.
