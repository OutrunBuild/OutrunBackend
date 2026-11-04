-- Up migration
-- 口径裁定 F-007 (omni slots always publish the readable-chain aggregate, never null):
-- the site's omni_raised fallback lands on size_uasset, so "never computed" must stay
-- distinguishable from "computed zero". The price lane's first-insert path
-- (src/lanes/price.ts writes only verse_id/raise_asset/market_cap_uasset) could create
-- the totals row before any lane computed a size, and NOT NULL DEFAULT 0 rendered that
-- unknown as a fabricated 0 on the card. Drop the default, make the column nullable,
-- and recompute every row from the stored per-chain rows (the same expression as
-- backfill's UPSERT_TOTALS_SQL) so existing DEFAULT-0 rows get the real sum.
-- Deployment: pause the structure and backfill lanes while this runs — the recompute
-- is a full-table rewrite and the index swap takes a SHARE lock (same runbook note
-- as 006).
ALTER TABLE verse_totals ALTER COLUMN size_uasset DROP NOT NULL;
ALTER TABLE verse_totals ALTER COLUMN size_uasset DROP DEFAULT;
-- Drop the ranking index before the rewrite so the UPDATE does not maintain it; the
-- recreated index is partial, matching market_cap/volume (口径: a verse without a
-- verified value never occupies the index).
DROP INDEX verse_totals_size;
UPDATE verse_totals t
SET size_uasset = (
  SELECT sum(m.genesis_raised + m.leverage_interest)
  FROM verse_metrics m WHERE m.verse_id = t.verse_id
);
CREATE INDEX verse_totals_size ON verse_totals (raise_asset, size_uasset DESC, verse_id DESC)
  WHERE size_uasset IS NOT NULL;

-- Down migration
UPDATE verse_totals SET size_uasset = 0 WHERE size_uasset IS NULL;
ALTER TABLE verse_totals ALTER COLUMN size_uasset SET NOT NULL;
ALTER TABLE verse_totals ALTER COLUMN size_uasset SET DEFAULT 0;
DROP INDEX verse_totals_size;
CREATE INDEX verse_totals_size ON verse_totals (raise_asset, size_uasset DESC, verse_id DESC);
