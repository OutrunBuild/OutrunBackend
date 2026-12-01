-- Up migration
-- A pre-fix threshold refresh committed threshold_state before its unbounded
-- progress batch. At design scale that batch could time out, leaving a
-- zero/negative marker whose rows still carry a positive progress_sort. The
-- reconcile lane cannot repair that shape: progressOf(threshold <= 0) is NULL,
-- so diffStructure skips the comparison, and the structure/backfill upserts
-- COALESCE a NULL progress back to the stored value. Drop only those
-- definitely-inconsistent markers; the next structure round reapplies the zero
-- threshold (NULL progress) under the normal write budget. Markers whose rows
-- are already NULL stay untouched.
DELETE FROM threshold_state ts
WHERE ts.min_total_fund IS NOT NULL
  AND ts.min_total_fund <= 0
  AND EXISTS (
    SELECT 1
    FROM verse_metrics m
    JOIN verse_totals t ON t.verse_id = m.verse_id
    WHERE m.chain_id = ts.chain_id
      AND t.raise_asset = ts.u_asset
      AND m.progress_sort IS NOT NULL
  );

-- Down migration
-- Irreversible data repair: the deleted markers are re-derived from the live
-- threshold by the structure lane on its next round.
