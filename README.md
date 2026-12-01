# outrun-backend

Standalone backend service for Outrun verse metrics. It is a **sibling of, and fully
independent from, the OutrunDapp frontend repo** — nothing here imports from
OutrunDapp at runtime; chain facts were copied into `config/chains.json` once
(see provenance below) so this repo is self-contained.

Responsibilities (growing task by task):

- Read onchain state for every memeverse across the three testnets (RPC + subgraph).
- Recompute verse metrics into two local derived tables, rebuildable via backfill:
  `verse_metrics` (one row per chain — sort keys and per-chain inputs) and
  `verse_totals` (one row per verse — aggregate card values: market cap, treasury,
  omni totals, 24h volume, staking APR, size).
- Expose a recompute trigger endpoint guarded by a shared token.

## Runtime shape

- **Zero build**: Node 24 native type stripping runs `.ts` sources directly
  (including relative `.ts` imports). There is no `build` script and no emitted JS;
  `pnpm typecheck` (`tsc --noEmit`) is check-only.
- **No framework**: Node built-ins + `pg`, `viem`, `zod`, `pino`, `node-pg-migrate`.
  No ORM, no Redis.
- **One dependency patch** (`patches/`, wired through `pnpm-workspace.yaml`):
  `node-pg-migrate` reads its ledger in insertion order instead of `run_on`
  order. `run_on` is a wall-clock stamp, so a clock that steps backwards (an
  NTP correction on a VM) makes a later migration look older than an earlier
  one; every later `migrate` then fails its order check, and with
  `--no-check-order` a `down` picks the wrong migration. Drop the patch once
  upstream orders by id; `tests/migrations.test.ts` guards it.
- TypeScript: ESM (`"type": "module"`), strict, `erasableSyntaxOnly`.

## Local startup

```bash
# 1. Postgres 16 on host port 5433 (user/db/password: outrun)
docker compose up -d --wait

# 2. Install (pnpm 11.24, Node >=24 <25)
pnpm install

# 3. Configure
cp .env.example .env        # then fill SUBGRAPH_URL_* and RECOMPUTE_TOKEN

# 4. Migrate + run
pnpm migrate
pnpm dev                    # node --watch src/worker.ts
```

## Scripts

| Script          | Command                        | Purpose                                                 |
| --------------- | ------------------------------ | ------------------------------------------------------- |
| `pnpm dev`      | `node --watch src/worker.ts`   | Worker with file-watch restart                          |
| `pnpm test`     | `vitest run`                   | Unit tests                                              |
| `pnpm typecheck`| `tsc --noEmit`                 | Type check (TS 7.0.2, no emit)                          |
| `pnpm migrate`  | `node-pg-migrate`              | Apply SQL migrations from `migrations/`                 |
| `pnpm backfill` | `node src/backfill.ts`         | Rebuild verse_metrics + verse_totals from onchain reads |
| `pnpm health`   | `node src/health.ts`           | Service health probe                                    |
| `pnpm seed`     | `node src/seed.ts`             | Seed local database                                     |

## Configuration

`src/config.ts` validates ENV once at startup via zod (`ConfigError` on failure) and
pins defaults: `priceLaneMs 600000` (10 min), `writeRate 500` (rows/second across
every lane in the worker process — one shared budget, spec §12), `searchMaxPages 20`,
`recomputePort 4176`.

**Required ENV** (see `.env.example`):

- `DATABASE_URL` — Postgres connection string.
- `RECOMPUTE_TOKEN` — shared secret for the recompute trigger endpoint.
- `SUBGRAPH_URL_421614` / `SUBGRAPH_URL_84532` / `SUBGRAPH_URL_11155111` — subgraph
  query endpoints, **required at runtime**. `config/chains.json` intentionally keeps
  empty-string placeholders; the ENV keys override them.

## config/chains.json provenance

Copied once from OutrunDapp (testnet deployments of 2026-11):

- Chain ids, names, environment: `OutrunDapp/lib/web3/chains.ts`
  (`TESTNET_CHAIN_IDS = [421614, 84532, 11155111]`).
- Public RPC defaults (first entry preferred, rest failover):
  `OutrunDapp/lib/web3/browser-rpc.ts` public endpoint table.
- Contract addresses: `OutrunDapp/deployments/421614.json`, `84532.json`,
  `11155111.json` — the Memeverse-protocol set (Memeverse*, POLend, POLSplitter,
  PrincipalToken/YieldToken, OmnichainMemecoinStaker, UniswapV4PoolManager,
  UAsset.*, GenesisCredit*). OutStake-domain (`Outrun*`), faucet and mock-fixture
  contracts are intentionally excluded. Note: 11155111 is the registration hub
  (`MemeverseRegistrationCenter`); the two spokes carry `MemeverseRegistrarOmnichain`.
- `treasuryWhitelist` is a **per-chain subset** of the spec §3.2 universe
  (UUSD/UETH/UBNB/USDC/USDT/WETH/WBNB): a chain lists only the assets that
  actually exist there and whose address is verifiable. Each entry is
  `{ symbol, address, decimals, priceFamily }` with
  `priceFamily ∈ uusd | native | stable | bnb` (UUSD and stablecoins at par;
  `native` = ETH-family feed for UETH/WETH; `bnb` = BNB-family feed for
  UBNB/WBNB). A native/bnb asset is priced only on a chain that lists it and
  has that family's feed; otherwise it stays in `treasury_assets` but makes the
  verse's `treasury_usd` NULL — no partial sum is published — and is reported
  as unpriced. A missing feed is never substituted with another asset's price.
  The current testnet set has no BNB feed, so a verse holding UBNB has
  `treasury_usd = NULL` (the card shows unavailable, not $0).
  A stored symbol that is absent from every landed chain's whitelist is not
  counted (spec §3.2 "白名单外不计入"); it stays in `treasury_assets` for audit
  and does not make the value NULL — only a whitelisted asset without a price
  does.
  An asset absent from a chain simply has
  no entry — it is never a zero-balance placeholder. The current testnet
  entries are the three uAssets only (addresses copied verbatim from
  `OutrunDapp/deployments/*.json`, 18 decimals); USDT/WBNB do not exist on this
  chain set and USDC/WETH addresses are not in deployments, so they are
  intentionally omitted. The mainnet round adds USDC/USDT/WETH/WBNB once those
  deployments exist. **UBNB needs a code change, not just config**: a BNB feed
  address in `chains.json` is not read today — `UsdPriceTable.bnb` is typed and
  populated as the literal `null`, and `src/prices/usd-snapshot.ts` has a single
  (native/ETH) feed read path. Pricing BNB requires adding a `bnbUsdFeed`
  config entry plus a second aggregator reader, then mapping it into
  `toTreasuryPriceSnapshot`.

**Known spec §10.3 deviation**: `NATIVE_FAMILY_CHAIN_ID = 11_155_111` in
`src/prices/usd-snapshot.ts` is hardcoded. Spec §10.3 says the feed mapping must
not hardcode chain ids (`PRICE_FEED_CHAIN_UETH=421614` style config). It is a
single documented constant: `config/chains.json` carries every chain's
`nativeUsdFeed` verbatim from the deployments, but only the
`NATIVE_FAMILY_CHAIN_ID` entry is read — UETH is priced on Ethereum Sepolia
(11155111), not Arbitrum Sepolia (421614), whose feed address is carried and
unused. It must move into config before a second native family is added.

Re-copy from those sources when deployments change; never import OutrunDapp code here.

## Database

Local Postgres 16 via `docker-compose.yml` (host `5433:5432`, healthcheck on
`pg_isready`). `verse_metrics` and `verse_totals` stay derived indexes of onchain
reads — onchain RPC/subgraph remains the single source of truth; `verse_metrics`
holds one row per chain (sort keys and per-chain inputs), `verse_totals` holds one
row per verse (aggregate card values); both are fully rebuildable (`pnpm backfill`).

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

Rows parked at the retry cap (`attempts >= 5`) are excluded from the gate on
purpose: the lanes never take them again, so they must not pin the site to live
forever. `pnpm health` reports each lane's depth split at that cap; the daily
reconcile or manual cleanup is what clears them.

**Upgrading an existing database**: `finished` is written only by a post-fix
backfill run. After deploying this version, run `pnpm backfill` once — it resumes
from the cursor, so an already-walked chain re-reads one timestamp group — to
stamp the marker. A chain whose gate is still closed stays closed until that run;
the gate only opens, never closes, so a chain that was already open is unaffected.
The gate is per chain and the site requires **every** configured chain to finish
before it reads the derived tables.

**Rebuilding the derived tables**: truncating `verse_metrics`/`verse_totals` also
requires clearing `sync_state.backfill_cursor` (or the whole `sync_state` row).
Otherwise the walk resumes at the old position, finishes on one timestamp group,
and reopens the gate over a partially reloaded table.

`pnpm health` also reports `lanes[]`: each lane's heartbeat age, cadence,
`stale` flag and last round error. The worker-level 30 s beat only proves the
process is alive; a lane older than 2x its cadence or carrying a `lastError`
flips `ok` to false (spec §8.1). A treasury event-feed failure (or a feed that
stops polling for 2x its cadence) is folded into the treasury lane's
`lastError`; a partial reconcile round is folded into the reconcile lane's
`lastError`. Both clear on the next clean round.
