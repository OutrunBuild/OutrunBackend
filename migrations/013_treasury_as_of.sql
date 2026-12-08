-- Up migration
-- Write-side version guard for the treasury columns: a balance snapshot carries
-- the DB clock captured before its RPC read, and `writeTreasury` may only
-- overwrite a stored snapshot whose read was older. `verse_totals.updated_at`
-- cannot serve here — every lane bumps it — so the version is scoped to the
-- columns the treasury lane owns. NULL means no balance read has versioned the
-- row; the next write applies. The rotation's revaluation never touches the
-- column: it re-prices stored assets and does not produce a newer balance read.
ALTER TABLE verse_totals ADD COLUMN treasury_as_of timestamptz;

-- Down migration
ALTER TABLE verse_totals DROP COLUMN treasury_as_of;
