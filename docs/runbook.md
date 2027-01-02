# Operations runbook

This runbook covers the verse-metrics worker and the local/self-hosted Postgres
deployment. The compose stack below is the local and self-hosted-Postgres
exception: it runs one worker container and the Postgres 16 container on the
same host. Host-run commands (`pnpm migrate`, `pnpm backfill`, `pnpm health`)
read `DATABASE_URL` from `.env` and connect to Postgres on `localhost:5433`; the
worker container overrides `DATABASE_URL` to the `postgres` service. The worker
holds the advisory lock, and lanes run only inside the worker; `pnpm backfill`
is the separate manual batch writer.

Production target with the OutrunDapp frontend on Vercel uses managed Postgres
instead of this compose Postgres container. The metrics VPS runs the worker,
the read-only Metrics API and the recompute endpoint behind Cloudflare Tunnel +
Access. The read-only Metrics API runs in its own process with `.env.metrics-api`
and the `outrun_ro` role; the Airdrop API and Signer Service run on separate VPS
boundaries. The Vercel frontend receives no `DATABASE_URL` and calls only the
authenticated backend API hostnames. The remote recompute client in OutrunDapp
remains a target; the direct read-only Postgres adapter is local/self-hosted
only.

The Season 1 Airdrop API, Signer Service, and claim reconciliation run in
separate processes with separate deployment and production requirements. See
`docs/spec.md` §12 and
`../Operation/sop/2026-12-28-season1-claim-deployment-and-resources.md`.

The compose commands below use both files:

```bash
docker compose -f docker-compose.yml -f compose.prod.yml <command>
```

`compose.prod.yml` carries the validated 4 vCPU / 8 GB Postgres settings.

## Branch protection

Repository branch protection must require the CI `check` and `security` jobs before merging.

## First deploy

1. `cp .env.example .env`; set `DATABASE_URL` for host-run commands
   (`postgres://outrun:<POSTGRES_PASSWORD>@localhost:5433/outrun`),
   `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB`, `RECOMPUTE_TOKEN` (at
   least 32 characters in production), and the three `SUBGRAPH_URL_*` values.
   Postgres publishes on loopback only. `chmod 600 .env`.
2. `docker compose -f docker-compose.yml -f compose.prod.yml up -d --wait postgres`
3. Apply migrations with no worker running. Host: `pnpm migrate` (against
   `localhost:5433`), or in the image:
   `docker compose -f docker-compose.yml -f compose.prod.yml run --rm --entrypoint pnpm worker migrate`.
   The image entrypoint is `deploy/entrypoint.ts`, so one-off commands override
   it with `--entrypoint pnpm`.
4. Build and start the worker:
   `docker compose -f docker-compose.yml -f compose.prod.yml up -d --build worker`
5. `pnpm backfill` (host), or
   `docker compose -f docker-compose.yml -f compose.prod.yml run --rm --entrypoint pnpm worker backfill`.
   A complete walk sets `backfill_cursor.finished`; the gate then opens once no
   retryable `dirty(treasury)` row remains (the worker drains the last ones).
6. Probe:
   `docker compose -f docker-compose.yml -f compose.prod.yml run --rm --entrypoint pnpm worker health`
   or host `pnpm health`. Exit 0 is healthy, 2 is unhealthy, 1 is a probe
   failure. Verify exit 0 and that `chains[].backfillDone` is true for every
   configured chain. Allow one lane cycle before expecting `ok: true` on a
   fresh start.

## Read-only metrics role

The production Metrics API reads only `verse_metrics`, `verse_totals`,
`sync_state`, and `service_heartbeat` with this role. After migrations,
provision the role as a database role with `CREATEROLE`:

```bash
psql "$DATABASE_URL" -v ro_password='<secret>' -f deploy/readonly-role.sql
```

Set the Metrics API process's `METRICS_API_DATABASE_URL` (in `.env.metrics-api`)
to the `outrun_ro` role. Do not copy this URL into Vercel or any browser-visible
environment. The script is idempotent; an existing role keeps its password.
Rotate with `ALTER ROLE`. Also set the role-level read-only default
(`ALTER ROLE outrun_ro SET default_transaction_read_only = on`) and verify the
pool option `-c default_transaction_read_only=on` against the target endpoint:
transaction-mode PgBouncer rejects startup options, so use the direct session
endpoint or the managed pooler's supported option path. The pool is built by
`createDatabasePool` so connection error listeners remain attached.

## Metrics API

`pnpm metrics-api` runs the loopback read-only API (`127.0.0.1:4181`,
`/v1/metrics/*`) using only `.env.metrics-api` and `.env.metrics-api.local`
(copy `.env.metrics-api.example`, mode `0600`). Production exposes it through
`cloudflared` (Cloudflare Tunnel + Access) to the Vercel server only; never
copy `METRICS_API_TOKEN` or Access credentials into the browser.

1. Provision `outrun_ro` (see above), then start the service:
   `sudo cp deploy/systemd/outrun-metrics-api.service /etc/systemd/system/`
   and `sudo systemctl enable --now outrun-metrics-api`.
   The unit sets `NODE_ENV=production`; container and direct production launches
   must set it themselves. Container deployments use the worker image with
   `--entrypoint node src/metrics-api.ts` and the same env file.
2. Verify liveness:
   `curl -H "Authorization: Bearer $METRICS_API_TOKEN" http://127.0.0.1:4181/v1/metrics/health`
   (200 means `SELECT 1` on `outrun_ro` succeeded).
3. Logs are structured JSON (requestId, route, status, latencyMs, outcome); no
   token or SQL parameter values are logged. The API reads only `outrun_ro`
   tables and cannot write.
4. Rotate `METRICS_API_TOKEN` without downtime: put the new token in
   `METRICS_API_TOKEN` and the old one in `METRICS_API_TOKEN_PREVIOUS`, restart
   the API, roll out the Vercel env, then remove the previous token and restart.
5. Price feed troubleshooting: `outcome: "fallback"` with unpriced UBNB rows is
   expected (UBNB has no feed); UETH RPC failures retain the last valid round
   for `METRICS_PRICE_RETENTION_MS` (default 5 min), then negative-cache for
   `METRICS_PRICE_FAILURE_TTL_MS` (default 10 s). Use `METRICS_PRICE_RPC_URL`
   (comma-separated for failover) for dedicated production HTTPS RPCs.
6. Rollback: the API has no schema migration. Roll back the backend image/commit
   and restart the service. Stopping the API makes Dapp degrade to live and is
   an emergency degraded mode, not a clean rollback; restore the previous
   service build or Dapp build instead.

## Upgrade

1. Stop the old worker:
   `docker compose -f docker-compose.yml -f compose.prod.yml stop worker`
2. Run migrations with no lane writing: `pnpm migrate` (or the
   `run --rm --entrypoint pnpm worker migrate` form above).
3. Build and start the new image:
   `docker compose -f docker-compose.yml -f compose.prod.yml up -d --build worker`.
   Set `OUTRUN_TAG=<version>` on the build to keep a rollback target; the
   default tag `local` is overwritten by each build.
4. Run `pnpm backfill` once; check `pnpm health` and
   `sync_state.backfill_done` (`chains[].backfillDone`).
5. Never run two workers: a second worker exits 78 and the container entrypoint
   maps that to exit 0, so `restart: on-failure:5` does not loop. Alert on the
   log line instead of the exit code.

## Rollback

1. Start the previous image:
   `OUTRUN_TAG=<previous-tag> docker compose -f docker-compose.yml -f compose.prod.yml up -d worker`.
   The tag must still exist locally; otherwise check out the previous commit
   and rebuild with that tag.
2. Do not roll a migration back. Once a shared database retains data,
   migrations are append-only. If the old code cannot run against the current
   schema, stop the worker and restore the last pre-migration dump (see Backup
   and restore).
3. Verify `pnpm health` after the worker starts.

## Exit 78 (worker busy)

The container log contains:

```text
worker busy (exit 78): another instance holds the advisory lock; not restarting
```

Another worker process holds the Postgres advisory lock. The container exits 0
because `deploy/entrypoint.ts` maps 78 to 0, so an exit-code monitor sees a
clean stop; alert on the log line. The worker logs use the json-file driver
(50 MB, 10 files); Postgres uses 10 MB, 3 files. Read them with
`docker compose -f docker-compose.yml -f compose.prod.yml logs worker`
(or `... logs postgres`).

Stop the duplicate worker; do not auto-restart in a loop. Exactly one instance
may hold the lock, so stop the old instance before starting the new one.

## Lane stale / gate closed / indexer not ready

`pnpm health` prints one JSON object and exits 0 (healthy), 2 (unhealthy) or 1
(the probe itself failed). Inspect:

- `ok` — false when the indexer is not ready, the worker heartbeat is stale, a
  chain lags, or any lane is stale or carries `lastError`.
- `indexer.ready` / `indexer.reason` — the worker's readiness record.
- `lanes[].stale` / `lanes[].lastError` — a lane is stale past 2x its cadence
  (structure 5 min, price 10 min, rollup 1 h, treasury 20 min, reconcile 1 d).
- `chains[].lagging`, `chains[].watermarkAgeSeconds`, `laggingChains`.
- `dirty[].pending` / `dirty[].exhausted` — retry depth per lane; rows at the
  cap (`attempts >= 5`) are never taken again and need reconcile or manual
  cleanup.

Data-quality counters (`sortKeyNullRatios`, `unpricedTreasuryAssetTotal`,
reconcile mismatches) do not flip `ok`.

Indexer not ready: the worker logs `indexer not ready: worker will not write
metrics until the probe passes` and retries with exponential backoff; until the
probe passes it writes only the readiness record. The probe requires the
subgraph to expose `lastActivityAt`, `totalLeveragedDebt`, and
`totalCreditInterest`, and the newest verse's `lastActivityAt` must be non-zero
(zero means the indexer backfill is incomplete). Fix the subgraph endpoint or
deployment; the worker recovers without a restart. Health reports the cause in
`indexer.reason`.

Gate closed: `sync_state.backfill_done` opens only after
`backfill_cursor.finished === true` and no retryable `dirty(treasury)` row
(`attempts < 5`) remains. A `--limit` run or a crash leaves the cursor partial
and cannot open it. The gate only opens, never closes. Run a complete
`pnpm backfill`; the worker re-evaluates the gate on every treasury tick, so the
worker can clear the last treasury retry without a second backfill.

Lane stale: read `docker compose -f docker-compose.yml -f compose.prod.yml logs worker`
for the lane's last error, check its dependencies (subgraph, RPC, price feed),
and restart the worker if it is wedged. Do not edit metric columns by hand;
fixes go through `dirty` rows and the owning lane.

## Health alerting

`pnpm health:alert` runs the liveness probe (same as `pnpm health --live`; no
data-quality scans) and delivers the result:

- `HEALTHCHECK_PING_URL` — healthchecks.io-style dead-man switch. Success pings
  the base URL; failure pings `<url>/fail`.
- `HEALTH_ALERT_WEBHOOK` — optional JSON webhook, POSTs `{ text, report }`.
- `TELEGRAM_BOT_TOKEN` + `TELEGRAM_CHAT_ID` — optional Telegram message.

Set the channels in `.env` (`chmod 600`; the ping URL and bot token are
secrets). Run `pnpm health:alert --dry-run` first; it prints the report and
whether each channel is configured, without sending.

Create the healthchecks.io check with a 5-minute period and a 10-minute grace,
configure its email/Telegram integration, and copy its ping URL into `.env`.
The timer runs every 5 minutes with the liveness probe (no null-ratio scans);
`pnpm health` remains the full report. The timer is what detects a dead host:
if pings stop, the service alerts after the grace period.

Install the systemd units on the deployment host:

```bash
sudo cp deploy/systemd/outrun-health-alert.service deploy/systemd/outrun-health-alert.timer /etc/systemd/system/
# edit WorkingDirectory, EnvironmentFile, ExecStart (absolute node path), User, and Group for the host
sudo systemctl daemon-reload
sudo systemctl enable --now outrun-health-alert.timer
```

Check one run and the timer:

```bash
sudo systemctl start outrun-health-alert.service
journalctl -u outrun-health-alert.service -n 20 --no-pager
systemctl list-timers outrun-health-alert.timer
```

Test the alert path: stop Postgres to force an immediate probe failure (the
script exits 1 and pings `/fail` on the next 5-minute tick), or stop the worker
and wait for the structure/price lane staleness window (10–20 minutes). Confirm
the notification, recover the service, and confirm the next success ping
recovers the check.

The timer runs on the host and needs the repo checkout and `pnpm install`; it
reads `DATABASE_URL` from `.env` (host `localhost:5433`). If the host has no
checkout, run the same script on the host against the published Postgres port,
or add it as a sidecar.

## Recompute unreachable

Local/self-hosted deployments call `POST http://127.0.0.1:4176/recompute` on
the host with the `x-recompute-token` header and a JSON body
`{ "chainId": <number>, "verseId": "<decimal string>" }`. Production Vercel
calls `OUTRUN_RECOMPUTE_URL` through Cloudflare Tunnel + Access with the same
header and body. Compose publishes the container port only on host loopback;
inside the container the listener binds `0.0.0.0` (`RECOMPUTE_HOST=0.0.0.0`).

With `RECOMPUTE_TOKEN` exported, check the endpoint:

```bash
curl -sS -o /dev/null -w '%{http_code}\n' \
  -X POST http://127.0.0.1:4176/recompute \
  -H "x-recompute-token: $RECOMPUTE_TOKEN" \
  -H 'content-type: application/json' \
  -d '{"chainId":421614,"verseId":"<verse-id>"}'
```

Any HTTP response proves the listener is up; 401 means the token differs from
the worker's. A connection error means the worker is stopped or the port is not
published. The frontend treats recompute failure as non-fatal (2.5 s timeout,
no throw), so a broken endpoint shows up as delayed write-after-write
visibility, not an error page. The token is never logged.

## Token rotation

1. Set the new `RECOMPUTE_TOKEN` in the worker `.env`.
2. Recreate the worker so it reads the new value:
   `docker compose -f docker-compose.yml -f compose.prod.yml up -d --force-recreate worker`.
   A plain `restart` keeps the environment the container was created with.
3. Set the same value in the frontend server environment (server-only, no
   `NEXT_PUBLIC_` prefix) and restart the frontend.
4. Verify with the curl check above. Do the two changes back-to-back: while the
   values differ, recompute returns 401 and the site falls back to the normal
   lane cadence for write-after-write visibility.
5. The token is never logged.

## Rebuild derived tables

Derived tables are rebuildable from chain/subgraph reads. Stop the worker
first: the reset deletes state rows while lanes would otherwise write.

1. Stop the worker:
   `docker compose -f docker-compose.yml -f compose.prod.yml stop worker`
2. Back up the database (see Backup and restore).
3. With `DATABASE_URL` exported, run in `psql "$DATABASE_URL"`:

```sql
BEGIN;
TRUNCATE verse_metrics, verse_totals, verse_volume_hour;
DELETE FROM hour_bucket_state;
DELETE FROM rollup_apr_state;
DELETE FROM sync_state;
DELETE FROM service_heartbeat WHERE id IN ('reconcile-start', 'reconcile-lane');
COMMIT;
```

   Deleting the whole `sync_state` row clears both `backfill_cursor` and
   `backfill_done`. Deleting the reconcile heartbeat rows releases the daily
   gate and its rotation cursors, so the first reconcile runs instead of
   skipping for a day. Clearing only the cursor is not enough: the gate only
   opens, so the site would keep reading a half-reloaded table.
4. Run a complete `pnpm backfill` (no `--limit`).
5. Start the worker:
   `docker compose -f docker-compose.yml -f compose.prod.yml up -d worker`
6. Wait for one reconcile cycle, then verify `pnpm health` is `ok` and
   `chains[].backfillDone` is true for every chain.

The backfill writes identity and structural rows, the `verse_totals`
identity/size row, and treasury balances; the price, omni, volume and APR
columns are filled by the worker lanes and the daily reconcile.

## Backup and restore

Back up before every migration and before rebuilding derived tables. With
`DATABASE_URL` exported (for the compose Postgres it is
`postgres://outrun:outrun@localhost:5433/outrun`):

- `pg_dump -Fc "$DATABASE_URL" -f outrun.dump`
- `pg_restore --clean --if-exists -d "$DATABASE_URL" outrun.dump`

`pg_dump` takes a consistent snapshot while the worker runs. Stop the worker
before `pg_restore`: `--clean` drops and recreates objects while lanes would
write.

Test the restore on a disposable database first, for example
`createdb outrun_restore`, restore into it, and point a scratch `DATABASE_URL`
at it for a `pnpm health` check.

## Account API (`/v1/referral/*` & `/v1/notify/*`), R2 DR & Notify Worker

`pnpm account-api` runs the loopback Account API (`127.0.0.1:4178`), serving
`/v1/account/health`, `/v1/referral/*`, and (when `TELEGRAM_NOTIFY_BOT_USERNAME`
is set) `/v1/notify/*`. Production exposes it via `cloudflared` (Cloudflare
Tunnel + Access) to Vercel server routes only; browsers never receive
`ACCOUNT_API_TOKEN` or Cloudflare Access credentials.

Daily off-site backups of `referral_codes` push deterministic gzipped JSONL
snapshots and manifests (including full EIP-712 proof columns) to a dedicated
private Cloudflare R2 bucket:

```bash
pnpm referral:backup
pnpm referral:restore --verify-only
pnpm referral:restore --apply
```

Install the backup systemd timer on the host:

```bash
sudo cp deploy/systemd/outrun-referral-backup.service deploy/systemd/outrun-referral-backup.timer /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now outrun-referral-backup.timer
```

`pnpm referral:backup` refuses to overwrite `<prefix>/latest.json` if `rowCount`
decreases relative to the previous snapshot (anti-shrink guard against accidental
truncation); override only after manual investigation with `--allow-shrink`.
`pnpm referral:restore` checks gzip/JSONL SHA-256 hashes, row counts, uniqueness,
and re-verifies every row's EIP-712 signature before writing inside one
transaction.

`pnpm notify-worker` runs the single-instance Telegram long-polling bot,
key-event on-chain scanners, and priority dispatcher (`NOTIFY_ADVISORY_LOCK_KEY = 742119025`;
exits with code `78` if a second instance starts).

1. Apply baseline migration `001_init.sql`: `pnpm migrate`.
2. Configure `ACCOUNT_API_TOKEN`, `ACCOUNT_APP_DOMAIN`, `TELEGRAM_NOTIFY_BOT_TOKEN`,
   `TELEGRAM_NOTIFY_BOT_USERNAME`, and `NOTIFY_PUBLIC_WEB_ORIGIN` (use a dedicated
   bot token separate from `TELEGRAM_BOT_TOKEN` used by `pnpm health:alert`).
3. Start `pnpm account-api` and `pnpm notify-worker` (never run two worker
   instances against the same bot token; do not auto-restart exit code `78`).
4. Verify liveness via `GET http://127.0.0.1:4178/v1/account/health` (Bearer auth)
   and `service_heartbeat.id = 'notify-worker'`.

## Candle RPC stream operations

Candles run outside the metrics worker. `candle-worker` holds one session-level
Postgres advisory lease per chain, maintains the in-memory unfinalized tail from
RPC logs, writes finalized `verse_candle_1m`/`verse_candle_1h` rows, and serves
the private History API on `127.0.0.1:4182` plus the local IPC Unix socket.
`candle-stream` is a separate loopback process on `127.0.0.1:4183` that carries
no database or server-RPC credentials and fans out SSE snapshots/bars/resets
from IPC. The metrics worker runs metrics lanes only.

### Prerequisites

- Migrations applied (`002_candle_stream.sql` adds `candle_pool`,
  `candle_stream_state`, `candle_backfill_checkpoint`; `003_drop_candle_sync_state.sql`
  removes `candle_sync_state`).
- `config/chains.json` has `candleStartBlock` and `candleFinality` per chain; a
  chain without `candleStartBlock` refuses candle startup/backfill instead of
  scanning from genesis.
- Dedicated/PAYG or self-hosted server RPC per chain: `RPC_URL_<chainId>` and
  `WS_RPC_URL_<chainId>`. The provider must support the required `eth_getLogs`
  block range for the chain's finality tail (Alchemy Free's 10-block range is
  insufficient for tail reconciliation). `CANDLE_LOG_RANGE_BLOCKS` and
  `CANDLE_MAX_POOLS_PER_FILTER` bound range/topic sharding and the backfill
  budget model. Browser read-only RPC and wallet providers never serve candles.
- Secrets: `CANDLE_API_TOKEN` (History API Bearer, production >=32 chars),
  `CANDLE_IPC_TOKEN` (worker/stream IPC, production >=32 chars),
  `CANDLE_STREAM_ALLOWED_ORIGINS` (exact comma-separated public origins, never
  `*`). Do not put `RPC_URL_*`/`WS_RPC_URL_*` secrets in the stream process
  environment or any client bundle. `CF-Connecting-IP` is only trusted when
  `CANDLE_STREAM_TRUST_CF_CONNECTING_IP=1` (or proxy trust via
  `CANDLE_STREAM_TRUST_PROXY=1`); leave both 0 elsewhere.

### Commands

```bash
pnpm backfill:candles --chain=<id> --dry-run        # budget report: blocks, getLogs calls, CU, hours
pnpm backfill:candles --chain=<id> --confirm-budget # resumable hour-window checkpointed history backfill
pnpm cutover:candles --dry-run                      # inspect cutover block/window/overlay before writing
pnpm cutover:candles                                # atomic tail repair + candle_stream_state init
pnpm candle-worker                                  # active worker (binds 127.0.0.1:4182 + IPC)
pnpm candle-worker                                  # second process = standby (competes for leases, binds nothing)
pnpm candle-stream                                  # public SSE on 127.0.0.1:4183
```

Backfill and cutover take the same per-chain lease as `candle-worker`; while a
live worker holds a chain lease they refuse to run. Each backfill window commits
rows and `candle_backfill_checkpoint` atomically before fetching the next window,
so an interrupted run rewinds to the first block of the checkpoint's hour,
rescans and rolls up that hour completely, and reloads `candle_pool`.
Non-dry-run backfill requires `--confirm-budget` or
`CANDLE_BACKFILL_CONFIRM_BUDGET=1`.

### First enable / cutover sequence

1. Stop the metrics worker and take a Postgres backup before the cutover.
2. For each chain, run `pnpm backfill:candles --dry-run`, confirm the provider
   range/CU/hour estimate, then run with `--confirm-budget` when rebuilding
   older finalized history. Confirm the run reaches the checkpoint you expect.
3. Run `pnpm cutover:candles --dry-run` then `pnpm cutover:candles`. Cutover
   resolves the finalized cutover block, recomputes the trailing 3-hour window
   ending at that block from RPC, deletes unfinalized 1m and incomplete 1h rows,
   verifies no row crosses `promoted_through_ts`, and initializes
   `candle_stream_state`
   (`finalized_block_*`, `promoted_through_ts`, `overlay_start_block/hash`,
   `registry_through_*`). It fails closed on unresolved pool metadata.
4. Start `pnpm candle-worker` (it binds `127.0.0.1:4182` and the IPC socket),
   then `pnpm candle-stream` (`127.0.0.1:4183`). Optionally start a second
   `candle-worker` as standby on the same host; it binds no port until it wins
   the leases. Port conflicts fail startup.
5. Expose `candles-api.<domain>` -> `127.0.0.1:4182` with Cloudflare Access
   service token (Vercel server presents `Authorization: Bearer CANDLE_API_TOKEN`
   plus `CF-Access-Client-Id/Secret`). Expose `candles-stream.<domain>` ->
   `127.0.0.1:4183` without Access (EventSource cannot carry service tokens),
   with Cloudflare rate limiting/WAF and caching/transform disabled; unmatched
   hostnames/paths return 404. The stream port serves no /v1/candles/history and
   the History port serves no /v1/candles/stream. The Dapp `connect-src` CSP
   contains only the public SSE origin.
6. Verify `pnpm health`: `candle.ready` must be true for all chains,
   `candle.stream` reports connections/topics, and `candle` stays true even
   while `indexer.ready` is false. Check `candle.chains[].promotedThroughTs`
   advances on the finality cadence and `lastReconcileError`/`lastFinalizeError`
   stay null.

### Standby, health and stalls

- A standby `candle-worker` writes no heartbeat and serves no port while it
  holds no chain lease. When the active process exits or loses its Postgres
  session, the standby acquires the lease, rebinds `127.0.0.1:4182`/IPC, rebuilds
  each chain from `overlay_start_block`, reconciles, and resumes broadcasting;
  `candle-stream` reconnects IPC automatically. Finalized history stays readable
  throughout.
- `candle.ready === false` or a held-but-not-ready chain: inspect
  `candle.chains[].reason`, `lastReconcileError`, `lastFinalizeError`,
  `barrierBlock`, `tailExceeded`, `wsConnected`, `finalizationMode`,
  `tagReliable`, and RPC request counters. Logs never contain RPC URLs/tokens
  (http/ws/wss redaction plus registered secrets).
- A metadata barrier (unpaired init/auth event, unknown-pool swap, Launcher or
  `decimals()` failure) pauses promotion before the barrier block; the buffer
  has a hard cap and pauses acceptance rather than dropping logs. Fix the RPC or
  registry cause; subsequent reconciles retry and clear the barrier.
- A finalized tag that errors or echoes latest falls back to the configured
  confirmation depth and is reported in health; a finalized stall, RPC outage,
  or tail exceeding `maxTailBlocks` degrades health without writing unfinalized
  rows. A tail above the cap promotes bounded chunks around `maxTailBlocks`
  (never the full tail; at most one minute beyond the cap to cross a minute
  boundary) until the overlay catches up; recovery reconciles from
  `overlay_start_block` before finalizing again.
- Reorgs roll back only the in-memory tail to the common ancestor, rebuild, and
  send SSE `reset` with a new `revision`; finalized rows are never rewritten. A
  reorg touching a recorded finalized block is rejected as a provider
  inconsistency.
- A slow SSE client exceeding `CANDLE_STREAM_MAX_BUFFERED_BYTES` is disconnected;
  connection/TTL/per-IP/per-prefix/per-ASN/per-topic quotas reject or fairly
  evict without stalling the worker.

### Rollback

Before the first `candle-worker` write, restore the pre-cutover Postgres backup
and stop the candle processes. After the stream has written finalized rows,
fix-forward or restore the pre-cutover backup. `candle_pool`,
`candle_stream_state`, and `candle_backfill_checkpoint` are additive tables;
rollback migrations only remove them when the backup already restores the
pre-cutover schema.

## Blame

`git config blame.ignoreRevsFile .git-blame-ignore-revs`
