-- Up migration
-- This migration fills omni_supply for verses whose inputs are complete. The
-- structure lane is the runtime writer; the guards below are deliberately
-- STRICTER than the runtime's readable-chain sum: the catch-up refuses to
-- publish a partial sum and leaves those verses to the reconcile channel.
--   * omni_complete: the omni family must be complete; the migration never
--     publishes a partial sum;
--   * landed set == stored-row set (checked in both directions via array
--     equality), so SUM over the verse's rows equals the landed-domain sum the
--     lane and the pending arm use;
--   * every row past genesis with a known supply — SUM ignores NULLs, so
--     without this guard a missing input would publish a partial sum here
--     (the runtime publishes partial sums on purpose; this catch-up does not).
-- Verses failing any guard stay NULL for reconcile's OMNI_PENDING channel
-- to heal as their inputs arrive. Idempotent: IS DISTINCT FROM makes
-- re-runs no-ops.
UPDATE verse_totals t
SET omni_supply = agg.sum_supply,
    updated_at = now()
FROM (
  SELECT m.verse_id, SUM(m.local_supply) AS sum_supply
  FROM verse_metrics m
  GROUP BY m.verse_id
) agg
WHERE t.verse_id = agg.verse_id
  AND t.omni_supply IS DISTINCT FROM agg.sum_supply
  AND t.omni_complete = true
  AND t.landed_chain_ids =
      (SELECT ARRAY(SELECT m2.chain_id FROM verse_metrics m2
                    WHERE m2.verse_id = t.verse_id ORDER BY m2.chain_id))
  AND NOT EXISTS (
    SELECT 1 FROM verse_metrics m3
    WHERE m3.verse_id = t.verse_id
      AND (m3.stage = 'genesis' OR m3.local_supply IS NULL)
  );

-- Down migration
-- Clear omni_supply values; the column has no writer in the down state.
UPDATE verse_totals SET omni_supply = NULL WHERE omni_supply IS NOT NULL;
