# ADR 3: `backfill_done` is derived state

- Status: accepted
- Date: 2026-12-11
- Production reader note (2026-12-29): the derived table is read by the
  OutrunBackend Metrics API, which enforces this gate before serving JSON to
  OutrunDapp. The Vercel frontend does not connect to Postgres directly.

## Context

The site reads the derived tables only when every configured chain has
completed its backfill, expressed as `sync_state.backfill_done`. The backfill
CLI is run manually and can be interrupted; treasury balance reads can fail and
queue retries that the worker drains later. If completion were a flag written
only by the CLI, a chain whose last retryable treasury row cleared after the CLI
exited would stay closed until someone ran another manual backfill, even though
the persisted state already proved the chain was ready.

## Decision

Derive `backfill_done` from persisted facts instead of assigning it to a
process.

- The gate opens for a chain when two facts hold:
  - `backfill_cursor.finished === true`; a `--limit` run or a crash leaves the
    cursor partial and cannot open it.
  - No retryable `dirty(treasury)` row remains (`attempts < 5`).
- The CLI and the worker run the same evaluation; the worker re-derives the
  gate on every treasury tick.
- The gate only opens. It records that a chain completed a backfill once, not
  that its data is fresh; freshness comes from the worker heartbeat and lag
  signals.
- Rows parked at the 5-attempt cap are excluded from the derivation. Lanes never
  take them again, so they must not pin the site to live; health reports them
  and reconcile or manual cleanup clears them.

## Consequences

- The worker can open the gate after clearing the last treasury retry, without
  a second manual backfill run.
- Rebuilding the derived tables must delete the whole per-chain `sync_state`
  row, both the cursor and the flag. Clearing only the cursor is not enough:
  the gate only opens, so the site would keep reading half-reloaded tables.
- Gate state survives process restarts because it is reconstructed from the
  cursor and the dirty queue, not from in-memory state.
- A chain that is permanently unable to clear its retryable treasury rows keeps
  the gate closed; the exhausted-row split prevents the cap itself from being
  the blocker.
