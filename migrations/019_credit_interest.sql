-- Up migration
-- Genesis launch progress counts real uAsset commitments only: standard Genesis capital plus
-- leveraged interest paid in uAsset, excluding the GenesisCredit-funded slice.
-- The subgraph exposes that credit slice as Verse.totalCreditInterest; this column stores it
-- per chain so threshold changes can recompute progress_sort without re-reading the subgraph.
-- Existing rows with leveraged interest are queued once for a structure re-read; rows without
-- leveraged interest have no credit-funded slice and keep the 0 default.
-- Deploy order: subgraph first. The worker's readiness probe refuses to start against an
-- indexer that does not expose totalCreditInterest.
ALTER TABLE verse_metrics ADD COLUMN credit_interest numeric(78,0) NOT NULL DEFAULT 0;

INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
SELECT chain_id, verse_id, 'structure', 0, now()
FROM verse_metrics
WHERE leverage_interest > 0
ON CONFLICT (chain_id, verse_id, lane) DO NOTHING;

-- Down migration
-- The queued re-reads are left in place: they only make the structure lane reprocess rows.
ALTER TABLE verse_metrics DROP COLUMN credit_interest;
