-- Up migration
-- omni_supply's first runtime writer lives in the structure lane (the F-008
-- fix); this migration is its one-time catch-up over the verses whose inputs
-- were already complete while the column was still dead. The guards below
-- reproduce that era's contract (complete-only) and are therefore
-- deliberately STRICTER than today's runtime: the lane later moved to the
-- readable-chain sum, so this one-time catch-up still refuses to publish a
-- partial sum and leaves those verses to the reconcile channel.
--   * omni_complete: the omni family was complete when this ran (as of this
--     migration the lane only wrote omni_supply alongside a complete
--     raised/holders write);
--   * landed set == stored-row set (post-006 invariant, checked in both
--     directions via array equality), so SUM over the verse's rows equals
--     the landed-domain sum the lane and the pending arm use;
--   * every row past genesis with a known supply — SUM ignores NULLs, so
--     without this guard a missing input would publish a partial sum here
--     (the runtime now does exactly that, on purpose).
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
-- Restores the pre-007 state: the column held no real values before this
-- migration ran (it has had no writer since 005 moved it).
UPDATE verse_totals SET omni_supply = NULL WHERE omni_supply IS NOT NULL;
