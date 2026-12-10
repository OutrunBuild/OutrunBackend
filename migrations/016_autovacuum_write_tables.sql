-- Up migration
-- The two write-heavy derived tables are rewritten every price/structure
-- round. The default 20% autovacuum scale factor lets a 1M-verse table
-- accumulate hundreds of thousands of dead tuples before a vacuum; at the
-- paced write rate that is hours of bloat between passes. Vacuum them at 2%
-- (plus an analyze at 1%) so dead tuples stay a small fraction of live rows
-- and the ranking indexes keep their shape.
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

-- Down migration
ALTER TABLE verse_metrics RESET (
  autovacuum_vacuum_scale_factor,
  autovacuum_vacuum_threshold,
  autovacuum_analyze_scale_factor
);

ALTER TABLE verse_totals RESET (
  autovacuum_vacuum_scale_factor,
  autovacuum_vacuum_threshold,
  autovacuum_analyze_scale_factor
);
