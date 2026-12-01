-- Up migration
-- The genesis market cap is funded from the genesis participation capital: normal funds plus
-- the leveraged PRINCIPAL the launcher borrows (POLend getTotalLeveragedDebt = totalLeveraged
-- interest x 1e18 / interestRate; MemeverseLauncherLib totalGenesisFunds), not from the interest
-- the user paid, which is only the price of borrowing it. The indexer now exposes
-- Verse.totalLeveragedDebt and this column stores it.
-- The column is nullable only for rows written before it existed: no lane writes NULL. Those
-- rows cannot be recomputed here (the debt needs the per-market interest rate, which lives
-- onchain), so every row that ever leveraged is queued for one structure re-read. The
-- structure lane drains the queue in batches until it is empty (or the round's drain
-- budget is spent), and each write enqueues dirty(price), so the market cap follows.
-- Rows without leveraged interest need no re-read:
-- the reader resolves their unknown debt to exactly 0 (nothing was borrowed).
-- Deploy order: subgraph first. The worker's readiness probe refuses to run against an indexer
-- that does not expose the field.
ALTER TABLE verse_metrics ADD COLUMN leverage_debt numeric(78,0);

INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
SELECT chain_id, verse_id, 'structure', 0, now()
FROM verse_metrics
WHERE leverage_interest > 0
ON CONFLICT (chain_id, verse_id, lane) DO NOTHING;

-- Down migration
-- The queued re-reads are left in place: they only make the structure lane reprocess rows.
ALTER TABLE verse_metrics DROP COLUMN leverage_debt;
