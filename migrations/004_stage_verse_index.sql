-- Up migration
-- The home page counts deployed economies with
--   SELECT count(DISTINCT verse_id) FROM verse_metrics WHERE stage IN ('locked','unlocked')
-- Every existing index leads with chain_id, so that aggregate falls back to a
-- full table scan. A (stage, verse_id) index does not help: DISTINCT needs a
-- single global verse_id ordering, so the planner sorts (or keeps scanning the
-- PK). Keying verse_id inside the exact stage predicate gives an index-only
-- scan already ordered by verse_id, with no Sort and no heap access.
CREATE INDEX verse_metrics_stage_verse
  ON verse_metrics (verse_id) WHERE stage IN ('locked', 'unlocked');

-- Down migration
DROP INDEX verse_metrics_stage_verse;
