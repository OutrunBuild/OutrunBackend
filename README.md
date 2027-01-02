# outrun-backend

Standalone backend for Outrun verse metrics and the Season 1 airdrop claim
flow. It is a **sibling of, and fully independent from, the OutrunDapp frontend
repo** — nothing here imports from OutrunDapp at runtime; metric chain facts
live in `config/chains.json`, while claim chain configuration comes from
`AIRDROP_*` environment variables.

The metrics runtime materializes the values the site displays into Postgres.
Production target with the OutrunDapp frontend on Vercel keeps the database
private and exposes only server-to-server HTTP services through Cloudflare
Tunnel + Access:

- **Read-only Metrics API:** the production data path for OutrunDapp's
  discovery and home metrics, served on loopback `127.0.0.1:4181`
  (`pnpm metrics-api`). It reads with the `outrun_ro` role, executes the
  readiness gate and cross-asset price conversion, and returns raw ranking
  rows plus prices; Dapp owns the signed pagination cursor. The Vercel frontend
  never receives `DATABASE_URL`.
- **`POST http://127.0.0.1:4176/recompute`:** token-guarded endpoint that
  refreshes one `(chainId, verseId)` immediately after a write. Vercel reaches
  it through a configurable authenticated Tunnel URL, not loopback.
- **Season 1 Airdrop API:** a separate loopback process at `127.0.0.1:4177`
  serving `/v1/airdrop/*` to the Dapp server through Cloudflare Tunnel +
  Access. It has no browser CORS and does not hold signing keys; the
  independent Signer Service signs and the separate reconcile process fills
  finalized on-chain records. See `docs/spec.md` §12.
- **Account API & Telegram Notify Worker:** a loopback process at
  `127.0.0.1:4178` (`pnpm account-api`) serving `/v1/account/health`,
  `/v1/referral/*`, and `/v1/notify/*` to the Dapp server through Cloudflare
  Tunnel + Access, plus the single-instance `pnpm notify-worker` long-polling
  Telegram bot with three high-risk on-chain scanners. See `docs/spec.md` §13,
  §15 and `docs/runbook.md`.

`verse_metrics`, `verse_totals`, `sync_state`, and `service_heartbeat` are
derived indexes of onchain/subgraph reads. `docs/spec.md` is the authoritative
description, including the rebuild procedure. The Dapp repository keeps its
local/test direct-Postgres adapter; production calls the read-only Metrics API
(`contracts/metrics-api.json`).

## Documentation

- `docs/spec.md` — system specification: data model, processes and lanes, read
  and write paths, capacity, configuration, deployment, observability,
  operations, and the verification gate.
- `docs/runbook.md` — first deploy, upgrade, rollback, backup/restore, and
  incident procedures.
- `docs/validation-plan.md` — production measurements still pending and their
  decision rules.
- `docs/adr/` — architecture decision records: why the zero-build runtime, lane
  ownership, derived backfill gate, migration ledger patch, and
  container/recompute bind are what they are.
- `contracts/` — cross-repo wire and schema fixtures pinned by
  `tests/contracts/`. The frontend vendors them under
  `contracts/outrun-backend/`; `pnpm invariants` compares the copies when both
  checkouts exist.
- `bench/README.md` — how to run and interpret the target-machine benchmarks.
- `AGENTS.md` — rules for changing the repo: cross-repo ABI, commands, and red
  lines.

## Local startup

Prerequisites: Node `>=26 <27`, pnpm 12.28, and Postgres 16 (the compose
service or an existing local instance). There is no build step: Node 26 native
type stripping runs the `.ts` sources directly. Every runtime script loads
`.env` then `.env.local` when present via `--env-file-if-exists`; `.env.local`
overrides and is git-ignored.

```bash
# 1. Configure local values (including a unique POSTGRES_PASSWORD)
cp .env.example .env

# 2. Postgres 16 on 127.0.0.1:5433 (skip if you already run one; set DATABASE_URL)
docker compose up -d --wait

# 3. Install dependencies
pnpm install

# 4. Finish .env with DATABASE_URL, SUBGRAPH_URL_* and RECOMPUTE_TOKEN
# optional: .env.local overrides .env for this machine (git-ignored)

# 5. Migrate + run
pnpm migrate
pnpm dev                    # node --watch src/worker.ts
```

## Scripts

| Script           | Command                                                        | Purpose |
| ---------------- | -------------------------------------------------------------- | ------- |
| `pnpm dev`       | `node --env-file-if-exists=.env --env-file-if-exists=.env.local --watch src/worker.ts`          | Worker with file-watch restart. |
| `pnpm check`     | `pnpm typecheck && pnpm lint && pnpm invariants && pnpm test`   | Local gate. |
| `pnpm verify`    | `pnpm typecheck && pnpm lint && pnpm invariants && pnpm coverage` | Delivery gate; same checks as CI. |
| `pnpm invariants`| `node scripts/check-invariants.ts`                              | Money/verse-id conversions, migration hashes, lane imports, cross-repo chain/address. |
| `pnpm invariants:update` | `node scripts/check-invariants.ts --update-migrations`   | Append new migration hashes; never rewrite an existing hash. |
| `pnpm audit:deps` | `node scripts/check-dependency-audit.mjs`                       | Production dependency advisories vs the accepted-advisories registry. |
| `pnpm test`      | `vitest run`                                                    | Unit and DB tests. |
| `pnpm test:watch`| `vitest`                                                        | Watch mode. |
| `pnpm coverage`  | `vitest run --coverage`                                         | Coverage report (v8). |
| `pnpm typecheck` | `tsc --noEmit`                                                  | Type check. |
| `pnpm lint`      | `biome check .`                                                 | Lint and format check. |
| `pnpm lint:fix`  | `biome check --write .`                                         | Apply lint/format fixes. |
| `pnpm format`    | `biome format --write .`                                        | Format only. |
| `pnpm hooks`     | `lefthook install --force`                                      | Install git hooks into `core.hooksPath` (pre-commit Biome, pre-push verify). |
| `pnpm migrate`   | `node --env-file-if-exists=.env --env-file-if-exists=.env.local ./node_modules/node-pg-migrate/bin/node-pg-migrate.js up` | Apply SQL migrations. |
| `pnpm airdrop-api` | `node --env-file-if-exists=.env --env-file-if-exists=.env.local src/airdrop-api.ts` | Run Airdrop API, or `import`, `seed-fixture`, `activate` snapshots. |
| `pnpm account-api` | `node --env-file-if-exists=.env --env-file-if-exists=.env.local src/account-api.ts` | Run the loopback Account API (`/v1/referral/*` and `/v1/notify/*`). |
| `pnpm notify-worker` | `node --env-file-if-exists=.env --env-file-if-exists=.env.local src/notify-worker.ts` | Run the single-instance Telegram Notify worker and scanners. |
| `pnpm signer-service` | `node --env-file-if-exists=.env.signer --env-file-if-exists=.env.signer.local src/signer-service.ts` | Run the independent signing service. |
| `pnpm airdrop-reconcile` | `node --env-file-if-exists=.env --env-file-if-exists=.env.local src/airdrop-reconcile.ts` | Run finalized-only airdrop reconciliation (`--once` for one pass). |
| `pnpm candle-worker` | `node --env-file-if-exists=.env --env-file-if-exists=.env.local src/candle-worker.ts` (private History API `127.0.0.1:4182`, per-chain lease; optional standby) |
| `pnpm candle-stream` | `node --env-file-if-exists=.env --env-file-if-exists=.env.local src/candle-stream.ts` (public SSE `127.0.0.1:4183`, IPC only, no DB/RPC creds) |
| `pnpm backfill:candles` | `node --env-file-if-exists=.env --env-file-if-exists=.env.local scripts/backfill-candles.ts` (`--dry-run`, `--confirm-budget`; resumable per-window checkpoint) |
| `pnpm cutover:candles` | `node --env-file-if-exists=.env --env-file-if-exists=.env.local scripts/cutover-candles.ts` (atomic tail repair + `candle_stream_state` init) |
| `pnpm backfill`  | `node --env-file-if-exists=.env --env-file-if-exists=.env.local src/backfill.ts`                | Backfill from onchain reads. |
| `pnpm health`    | `node --env-file-if-exists=.env --env-file-if-exists=.env.local src/health.ts`                  | Health snapshot (JSON; exit 0/2/1). |
| `pnpm health:alert` | `node --env-file-if-exists=.env --env-file-if-exists=.env.local scripts/health-alert.ts`     | Health probe + healthchecks.io ping / webhook / Telegram; `--dry-run`. |
| `pnpm seed`      | `node --env-file-if-exists=.env --env-file-if-exists=.env.local src/seed.ts --synthetic=<rows>` | Seed a local database. |

Database suites use `DATABASE_URL_TEST`; `tests/setup.ts` defaults it to the
local unix-socket URL when unset, so they run by default, and an explicitly
empty value skips them. They share one database and run sequentially.

## Configuration

Required environment variables for the metrics worker:

- `DATABASE_URL` — Postgres connection string.
- `RECOMPUTE_TOKEN` — shared secret for the recompute endpoint.
- `SUBGRAPH_URL_421614` / `SUBGRAPH_URL_84532` / `SUBGRAPH_URL_11155111` —
  subgraph query endpoints, required at runtime.

All optional variables, their defaults, units, and the `config/chains.json`
manifest rules are in `docs/spec.md#7-configuration`. Airdrop API, Signer Service
and reconciliation variables, production enforcement, and the separate
`.env.signer` boundary are in `docs/spec.md` §12.

## Production

Production uses managed Postgres, a metrics VPS running the metrics worker and
read-only Metrics API (`pnpm metrics-api`, `.env.metrics-api`), a separate
Airdrop API VPS with reconciliation, and a private Signer Service VPS with AWS
KMS. Backend HTTP services bind loopback
and are exposed only through Cloudflare Tunnel + Cloudflare Access service
tokens for the Vercel frontend. The Vercel frontend never connects to
Postgres.

The existing compose stack remains the local and self-hosted-Postgres
exception. The metrics target box (4 vCPU / 8 GB) uses the override validated
by `bench/`:

```bash
# existing install (Postgres and worker already running): recreate the stack
docker compose -f docker-compose.yml -f compose.prod.yml up -d --wait
```

A fresh self-hosted host must start Postgres and apply migrations before the
worker; follow the first-deploy steps in `docs/runbook.md`.
`compose.prod.yml` carries the validated Postgres settings and the worker
service; stock `docker-compose.yml` stays the local default. The worker
publishes recompute on host loopback only (`127.0.0.1:4176:4176`) and holds the
Postgres advisory lock, so exactly one instance may run. Follow
`docs/runbook.md` for first deploy, upgrades, rollback, token rotation, backup
and restore, and the exit-78 duplicate-worker procedure.

The Airdrop API, Signer Service, and claim reconciliation deploy separately from
the metrics compose stack. Production requires the split topology, AWS KMS for
signing, managed Postgres, shared rate limiting, Cloudflare Tunnel + Access for
the Vercel server-to-server calls, and private service-to-service networking.
See `docs/spec.md` §12 and
`../Operation/sop/2026-12-28-season1-claim-deployment-and-resources.md`.

## Candle RPC stream

Candles are outside the metrics worker: `pnpm candle-worker` owns the per-chain
Postgres advisory lease, RPC log subscription/reconciliation, in-memory
unfinalized tail, finalized `verse_candle_1m`/`verse_candle_1h` writes, and
the private History API on `127.0.0.1:4182`. `pnpm candle-stream` is a
separate loopback SSE process on `127.0.0.1:4183` that receives snapshots/bars/
resets over bounded local IPC and holds no database or RPC credentials. Set
`RPC_URL_<chainId>`/`WS_RPC_URL_<chainId>` (PAYG/dedicated RPC whose
`eth_getLogs` range covers the chain's finality tail), `CANDLE_API_TOKEN`,
`CANDLE_IPC_TOKEN`, and `CANDLE_STREAM_ALLOWED_ORIGINS`; the Dapp calls the
History API server-side only and connects browsers to the public SSE origin.
Use `pnpm backfill:candles --dry-run` then `--confirm-budget` for history and
`pnpm cutover:candles` to repair and initialize `candle_stream_state`. The
metrics worker does not mount the old Graph candle lane. Full boundaries are
in `docs/spec.md` §16 and `docs/runbook.md`.
