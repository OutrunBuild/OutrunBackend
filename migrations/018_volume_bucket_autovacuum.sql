-- Up migration
-- The shared hour-bucket ingestion turns verse_volume_hour into a write-hot
-- table: the price lane updates the current hour's buckets every round and the
-- rollup sums the local window. Vacuum at the same 2% threshold as the two
-- metric tables instead of the 20% default.
ALTER TABLE verse_volume_hour SET (
  autovacuum_vacuum_scale_factor = 0.02,
  autovacuum_vacuum_threshold = 1000,
  autovacuum_analyze_scale_factor = 0.01
);

-- Down migration
ALTER TABLE verse_volume_hour RESET (
  autovacuum_vacuum_scale_factor,
  autovacuum_vacuum_threshold,
  autovacuum_analyze_scale_factor
);
