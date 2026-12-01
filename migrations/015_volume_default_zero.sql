-- Up migration
-- 24h volume is always computable from verse_volume_hour: a verse with no
-- trades in the window has a real zero, not an unknown (spec §7: a freshly
-- launched verse that has not traded yet is 0 and belongs in the volume
-- ranking). Backfill the pre-invariant rows and default every new verse_totals
-- row to 0, so the rollup lane never needs a stale-bucket scan just to publish
-- the zero.
UPDATE verse_totals SET volume_uasset_24h = 0 WHERE volume_uasset_24h IS NULL;
ALTER TABLE verse_totals ALTER COLUMN volume_uasset_24h SET DEFAULT 0;

-- Down migration
-- The backfill is one-way (NULL vs a real 0 cannot be reconstructed); only the
-- schema default is reverted.
ALTER TABLE verse_totals ALTER COLUMN volume_uasset_24h DROP DEFAULT;
