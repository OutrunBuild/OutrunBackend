# ADR 2: Lane ownership and the single-writer rule

- Status: accepted
- Date: 2026-12-11

## Context

Multiple lanes converge on the same rows: `verse_metrics` is one row per
`(chain_id, verse_id)` and `verse_totals` is one row per verse, while structure,
price, rollup, treasury, and reconcile each maintain part of those rows. If a
lane writes a column it does not own, a later round can overwrite a fresher
value, and the version guards that keep derived rows consistent stop meaning
anything. Some repairs also cross lane boundaries: reconcile detects a supply
drift and queues it for structure, and backfill writes structure and treasury
data in bulk.

## Decision

Assign every metric column to exactly one writer and route all other work
through that writer.

- Each lane owns a fixed set of columns: structure owns identity, structure
  columns, `local_supply`, and `omni_*`; price owns the market values, the
  per-chain cap, and `verse_totals.market_cap_uasset`; rollup owns
  `volume_uasset_24h` and `staking_apr`; treasury owns `treasury_assets`,
  `treasury_usd`, and `treasury_as_of`; reconcile additionally owns missing-row
  inserts and the daily `local_supply` re-read.
- `verse_volume_hour` follows the same split: price ingests the current and
  previous hour buckets and fills older 25 h history in 6 h chunks while its
  cursor catches up; rollup reads the table to compute volume, reads only the
  gap when a chain's cursor lags the last complete hour, and prunes buckets
  older than 25 h; reconcile repairs the 25 h window.
- Cross-lane problems are queued as `dirty(lane)` and executed by the owning
  lane. They are never written directly.
- `recompute` does not implement a second write path. It forces the target verse
  through the real structure and price lanes with a scoped dirty store and
  ambient scans suppressed, and it does not advance the shared hour-bucket
  cursor.
- `backfill` is a batch writer of structure and treasury columns under the same
  column definitions and version guards, and queues `dirty(price)` for every row
  it writes; a treasury failure queues `dirty(treasury)`.

## Consequences

- Adding a metric starts with choosing its owner and its table; a metric that
  needs two owners is a signal that the value is being maintained twice.
- A cross-lane event can leave a row temporarily stale. The bounded `dirty`
  queue (5 attempts with backoff) and the health report make the residue
  visible.
- Manual column edits bypass the version guards and desync the derived tables
  from chain/subgraph reads. The supported repair is a `dirty` row plus a round
  of the owning lane; manual SQL is limited to clearing parked `dirty` rows.
- The dirty queue is the coordination point between lanes, so its retry cap and
  backoff bound how long a cross-lane repair can take.
