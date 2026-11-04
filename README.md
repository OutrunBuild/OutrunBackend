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
  has that family's feed; otherwise it stays in `treasury_assets` but is
  excluded from `treasury_usd` and reported as unpriced — a missing feed is
  never substituted with another asset's price. The current testnet set has no
  BNB feed, so UBNB is intentionally unpriced (not valued at the ETH price).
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
single documented constant (the Ethereum Sepolia feed) used because the current
chain set has exactly one native feed; it must move into config before a second
native family is added.

Re-copy from those sources when deployments change; never import OutrunDapp code here.

## Database

Local Postgres 16 via `docker-compose.yml` (host `5433:5432`, healthcheck on
`pg_isready`). `verse_metrics` and `verse_totals` stay derived indexes of onchain
reads — onchain RPC/subgraph remains the single source of truth; `verse_metrics`
holds one row per chain (sort keys and per-chain inputs), `verse_totals` holds one
row per verse (aggregate card values); both are fully rebuildable (`pnpm backfill`).
