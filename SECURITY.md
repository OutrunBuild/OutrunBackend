# Security policy

## Reporting a vulnerability

Report suspected vulnerabilities privately. If this repository is hosted on
GitHub, use the repository's **Security** tab and choose **Report a
vulnerability** to open a private security advisory. If that flow is not
available, contact the repository owner privately through the same channel used
to distribute the repository. Do not open a public issue, pull request, or
discussion for an unpatched vulnerability.

Include the affected revision or deployment, the reproduction steps, the
impact, and any suggested fix. The repository owner coordinates disclosure
after a fix is available.

## Recompute token

`RECOMPUTE_TOKEN` is a shared secret between the worker and the OutrunDapp
server runtime. In production the caller is a Vercel server function.

- The worker compares it in constant time; a missing or different token
  returns `401`.
- It is never logged. Do not add it to log fields, error messages, heartbeat
  notes, health output, or crash reports.
- Keep it server-side. Never expose it to the client bundle, a browser-visible
  variable (for example a `NEXT_PUBLIC_` value), or any static asset. Only the
  Dapp server's recompute caller may read it.
- Rotate the worker and the frontend together. Set the new value in the worker
  environment and recreate the worker, then set the same value in the frontend
  server environment and restart the frontend. While the values differ,
  recompute returns `401` and the site falls back to the normal lane cadence for
  write-after-write visibility; it is not an error page. The two changes are
  made back-to-back.
- If the token may have leaked, rotate it immediately. It is the only
  authentication on the endpoint.
- In production, use at least 32 characters; `loadConfig` rejects a shorter
  token when `NODE_ENV=production`.

## Recompute endpoint exposure

- The listener binds `127.0.0.1` by default (`RECOMPUTE_HOST`). Host-run
  processes must keep that default.
- The container binds `0.0.0.0` only so the published port works. Compose
  publishes `127.0.0.1:4176:4176`, so the port is reachable from the host
  loopback only, not from other hosts.
- Do not change the publish to `0.0.0.0:4176`, add a host-network deployment,
  or open an inbound firewall port. Local/self-hosted callers use the loopback
  contract directly. Production Vercel callers use `OUTRUN_RECOMPUTE_URL`
  through Cloudflare Tunnel + Access; the local listener remains plain HTTP
  behind loopback and `cloudflared` terminates the public path at the
  authenticated Cloudflare edge.
- Production accepts recompute only when both Cloudflare Access service-token
  authentication and `x-recompute-token` succeed. The endpoint is not exposed
  as an unauthenticated public API.
- The cross-repo read surface is the authenticated, read-only Metrics API plus
  the separate Airdrop API. The site never receives direct Postgres credentials.

## Secrets and `.env`

- `.env` is git-ignored (only `.env.example` with placeholders is tracked) and
  excluded from the Docker build context. Never commit it, copy it into an
  image, or pass its values as build arguments.
- On the deployment host, restrict `.env` to the deployment user:
  `chmod 600 .env`. The worker container reads it at runtime through
  `env_file`.
- Keep `RECOMPUTE_TOKEN`, `DATABASE_URL`, and the `SUBGRAPH_URL_*` values out of
  shell history, CI logs, and error output. The subgraph URLs commonly contain
  provider API keys.
- Rotate a secret after any exposure, including a screenshot, log paste, or
  support bundle that contains it.

## Database credentials and least privilege

- The `outrun/outrun` credentials in `docker-compose.yml` and
  `compose.prod.yml` are local-development defaults. For any shared or
  network-reachable deployment, set a unique password, update both the Postgres
  service and the worker's `DATABASE_URL`, and store the value as a secret
  rather than in a committed compose file.
- Give the production Metrics API a dedicated read-only role: `SELECT` only on
  the tables it reads (`verse_metrics`, `verse_totals`, `sync_state`,
  `service_heartbeat`). `deploy/readonly-role.sql` provisions it; run the
  script as a role with `CREATEROLE`. The Vercel process and browser never
  receive this role's URL. Do not give the Metrics API the worker's
  write-role credentials.
- The worker, `pnpm backfill`, and `pnpm migrate` need write access to the
  schema they maintain. Do not run them as a Postgres superuser when a
  schema-scoped role is sufficient. `pnpm health` and `pnpm seed` are separate
  commands with their own access needs; `pnpm seed` refuses non-local databases
  unless explicitly overridden.
- Both compose files publish Postgres on host loopback only (`127.0.0.1:5433`).
  Stop publishing the port when host-run commands are not needed. Compose
  requires `POSTGRES_USER`, `POSTGRES_PASSWORD`, and `POSTGRES_DB`; set a unique
  password and never reuse the `.env.example` local value on a shared host.
