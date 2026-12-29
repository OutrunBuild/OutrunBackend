# ADR 5: Docker bridge networking and the recompute bind

- Status: accepted
- Date: 2026-12-11
- Scope note (2026-12-29): this decision still governs local and self-hosted
  Compose deployments. Production Vercel callers use configurable
  `OUTRUN_RECOMPUTE_URL` through Cloudflare Tunnel + Access; the backend host
  still has no public inbound port and the listener remains behind loopback.

## Context

The site calls the recompute endpoint at the fixed contract
`http://127.0.0.1:4176/recompute`, while the production worker runs in a
container. A process inside a container cannot bind the host's loopback
address. If the worker instead binds `0.0.0.0` and the port is published on all
host interfaces, the token-guarded endpoint becomes reachable from the network.
Postgres is also split between host-run commands and the containerized worker,
which need different addresses for the same database.

## Decision

Use Compose's default bridge network and keep the host-side port on loopback.

- The project uses one default bridge network. The worker reaches Postgres at
  `postgres:5432`; host-run commands use the published `localhost:5433`.
- `RECOMPUTE_HOST` defaults to `127.0.0.1` for processes running on the host.
- The compose worker sets `RECOMPUTE_HOST=0.0.0.0` so the listener is reachable
  from the published port, and publishes only `127.0.0.1:4176:4176`.
- `deploy/entrypoint.ts` spawns `src/worker.ts`, forwards SIGINT/SIGTERM,
  re-raises a signal that killed the child, maps exit 78 (`WorkerBusyError`,
  another instance holds the advisory lock) to 0 after logging
  `worker busy (exit 78): another instance holds the advisory lock; not restarting`,
  and passes other exit codes through (`null` becomes 1).

## Consequences

- The endpoint has no host exposure beyond loopback. Inside the project bridge
  only services on that network can reach the container port, and the only
  other service is Postgres.
- The token remains mandatory: loopback and the port publish are additional
  boundaries, not a replacement for `RECOMPUTE_TOKEN`.
- A duplicate worker exits 78 and is mapped to a clean exit, so
  `restart: on-failure:5` does not loop. Monitoring must alert on the log line,
  not on the exit code.
- Signal forwarding preserves normal container shutdown, and the compose
  `stop_grace_period: 40s` exceeds the worker's 30 s `SHUTDOWN_GRACE_MS` hard
  exit.
