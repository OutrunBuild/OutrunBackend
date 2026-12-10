-- Up migration
-- Incremental VerseHourData ingestion cursor. The price lane writes the
-- current 1h bucket window every round; `through_hour` is the last hour start
-- it has ingested from the 25h retention history, so a restart or a worker
-- outage fills only the missing hours instead of re-reading the whole window.
-- The rollup lane sums `verse_volume_hour` locally; the daily reconcile
-- re-reads the 25h window for late indexer/reorg corrections.
CREATE TABLE hour_bucket_state (
  chain_id      integer PRIMARY KEY,
  through_hour  bigint NOT NULL,
  updated_at    timestamptz NOT NULL DEFAULT now()
);

-- Down migration
DROP TABLE hour_bucket_state;
