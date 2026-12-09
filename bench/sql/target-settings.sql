-- Per-table autovacuum settings for the write-heavy derived tables. The default
-- 20% scale factor lets a 1M-verse table accumulate hundreds of thousands of
-- dead tuples before a vacuum; at 5000 rows/s that is hours of bloat.
ALTER TABLE verse_metrics SET (
  autovacuum_vacuum_scale_factor = 0.02,
  autovacuum_vacuum_threshold = 1000,
  autovacuum_analyze_scale_factor = 0.01
);

ALTER TABLE verse_totals SET (
  autovacuum_vacuum_scale_factor = 0.02,
  autovacuum_vacuum_threshold = 1000,
  autovacuum_analyze_scale_factor = 0.01
);
