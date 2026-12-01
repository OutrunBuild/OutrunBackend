-- Up migration
-- The APR read is change-driven: `Vault.lastRateAt` is the change signal and
-- `changed_through` is this lane's per-chain watermark. `sweep_cursor` keeps the
-- first pass over a populated table bounded instead of one round that must hold
-- every vault in memory; the first sweep uses a larger page budget and a
-- completed sweep is redone weekly to heal vaults whose verse mapping arrived
-- late. `failures` counts consecutive degraded rounds for this chain (0 = its
-- APR anchors were proved fresh), which gates the quiet-window decay per chain.
-- `verse_totals.last_rate_at` is the accrual the stored APR came from and
-- `apr_chain_id` is the chain that supplied it, so the decay (no accrual for a
-- whole 7d window -> 0) is a local UPDATE gated by that chain's sweep freshness
-- instead of a Graph re-read of every vault. NULL means no valid accrual was
-- recorded (degraded read), which the decay must not turn into a fabricated 0.
CREATE TABLE rollup_apr_state (
  chain_id        integer PRIMARY KEY,
  changed_through bigint,
  sweep_cursor    text,
  swept_at        bigint,
  failures        integer NOT NULL DEFAULT 0,
  bootstrapped    boolean NOT NULL DEFAULT false
);

ALTER TABLE verse_totals ADD COLUMN last_rate_at bigint;
ALTER TABLE verse_totals ADD COLUMN apr_chain_id integer;

-- The decay's due scan: only non-zero rows can decay, and last_rate_at orders
-- the batch so a backlog never re-scans the whole table per batch.
CREATE INDEX verse_totals_decay_due
  ON verse_totals (last_rate_at)
  WHERE (staking_apr <> 0::numeric OR staking_apr IS NULL) AND last_rate_at IS NOT NULL;

-- Down migration
DROP INDEX IF EXISTS verse_totals_decay_due;
ALTER TABLE verse_totals DROP COLUMN apr_chain_id;
ALTER TABLE verse_totals DROP COLUMN last_rate_at;
DROP TABLE rollup_apr_state;
